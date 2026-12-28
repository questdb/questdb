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

package io.questdb.griffin.bind;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CharacterStoreEntry;
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.HintArguments;
import io.questdb.griffin.PostOrderTreeTraversalAlgo;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.SubqueryCompiler;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.ForwardingPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanReadIds;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.std.AbstractLowerCaseCharSequenceHashSet;
import io.questdb.std.BoolList;
import io.questdb.std.Chars;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjectPool;
import io.questdb.std.RetainedCapacity;
import io.questdb.std.RetainedRoom;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The binding context the planner's binder services share: the statement's pools and preparations, the expression
 * stage, the temporaries whose every use is a leaf step and the {@link BindScope} of the query binding now.
 */
final class BindContext implements Mutable {
    static final int MIN_RETAINED_SELECT_OVERRIDES = 8;
    // the most predicates combinePredicates() nests one inside the other
    private static final int MAX_PREDICATE_CHAIN = 128;
    final ObjectPool<ExpressionNode> bindingExpressions;
    final CharacterStore characterStore;
    /**
     * The input of an expression that reads no columns.
     */
    final OutputSchema emptySchema;
    final BoundExpressionRewriter expressionRewriter;
    final FunctionBinder functionBinder;
    final FunctionFactoryCache functionFactoryCache;
    // The outermost view whose authority covers scans and expression sub-queries currently binding, or null when
    // binding the statement's own text, a PIVOT IN sub-query or a sub-query of an earlier-release view, see
    // SqlBinder.bindQuery() and FunctionBinder.enterSubqueryView().
    ExpressionNode activeViewExpr;
    // While non-null, promoteNoArgFunctions() records the name and position of each bare name of the query's own text
    // that it reads as a call. clear() leaves the sink as it is: the caller that arms it disarms it.
    ObjList<String> bareNoArgCallNames;
    IntList bareNoArgCallPositions;
    // The views whose bodies the binder is binding, outermost first, see SqlBinder.bindQuery(): a model binding with
    // none is of the query's own text, see promoteNoArgFunctions().
    final ObjList<SqlExecutionContext.TableFunctionView> expandedViews = new ObjList<>();
    // Whether promoteNoArgFunctions() rejects a bare name of the query's own text that names a zero-argument function,
    // see SqlBinder.setRejectingBareNoArgCalls(). clear() leaves it as it is: the caller that sets it resets it.
    boolean isRejectingBareNoArgCalls;
    // Whether the statement binding is the SELECT of a view definition, whose dependencies the binder collects, see
    // SqlBinder.setViewDefinitionCompile(). clear() leaves it as it is: the caller that sets it resets it.
    boolean isViewDefinitionCompile;
    // The sub-queries binding now whose rows binding reads and keeps only the values of, such as a PIVOT IN sub-query:
    // the plan reads none of their tables, see PlanTable.isReadByPlan().
    int valueSubqueryDepth;
    final FunctionInstantiator functionInstantiator;
    final TableFunctionSources functionSources;
    final PlanNodePools planNodes;
    final HintArguments hintArguments = new HintArguments();
    final PlanHints planHints;
    final PlanReadIds planReadIds;
    final PlanTables planTables;
    final ObjectPool<ExpressionNode> syntheticNodes;
    /**
     * The objects the statement names besides the tables it binds, each as the statement writes it: the views it
     * expands, the objects its table-name functions and SHOW statements name, and a name in a FROM clause that a
     * function rather than a table answers. A view records them as dependencies with no columns, see
     * {@link SqlBinder#getNamedObjects()}. Each is a string of its own, which outlives the tokens of the parsed text.
     * Only the SELECT of a view definition records them, see {@link #addNamedObject}.
     */
    final ObjList<String> namedObjects = new ObjList<>();
    /**
     * The ids of the output columns the binder creates by expanding a wildcard of a SELECT list, see
     * {@link WildcardReads}. Only the SELECT of a view definition records them, see {@link #addWildcardColumn}.
     */
    final IntHashSet wildcardColumnIds = new IntHashSet();
    final IntList tmpOuterColumns;
    final OutputSchema tmpScope;
    final ObjectPool<WindowExpression> windowSyntax;
    // whether each call of rowCountCalls counts every row, see classifyRowCount()
    private final BoolList rowCountAnswers = new BoolList();
    // the calls classifyRowCount() classified in this compile
    private final ObjList<ExpressionNode> rowCountCalls = new ObjList<>();
    // the select overrides that the pool keeps once its statement ends, see trimSelectOverrides()
    private final RetainedCapacity retainedSelectOverrides = new RetainedCapacity(MIN_RETAINED_SELECT_OVERRIDES);
    private final BindScopeStack scopes;
    // the room the map of the select overrides needed in its recent statements, see trimSelectOverrides()
    private final RetainedRoom selectOverrideMapRoom;
    private final ObjList<SelectOverrides> selectOverridePool = new ObjList<>();
    private final ObjObjHashMap<QueryModel, SelectOverrides> selectOverrides = new ObjObjHashMap<>();
    // type and position of each key the statement binds that a map key cannot hold, see addKey()
    private final IntList unsupportedKeys = new IntList();
    /**
     * The query block being bound is a set-operation branch: the set operation binds the trailing
     * ORDER BY and LIMIT the parser places on its last branch, so no branch binds them itself. Every query level
     * resets it while it binds.
     */
    boolean isSetOperationBranch;
    // the most select overrides that a binding of the statement took from the pool
    private int peakSelectOverrideCount;
    private int selectOverrideCount;

    /**
     * The context of the planner's binder; the statement's preparations, the expression rewriter and the function
     * instantiator are the planner's, and the rewriter and instantiator share the scope temporary with this context.
     */
    BindContext(
            SubqueryCompiler subqueryCompiler,
            FunctionParser functionParser,
            BindScopeStack scopes,
            ObjectPool<ExpressionNode> bindingExpressions,
            CharacterStore characterStore,
            OutputSchema emptySchema,
            PlanNodePools planNodes,
            PlanTables planTables,
            TableFunctionSources functionSources,
            BoundExpressionRewriter expressionRewriter,
            FunctionInstantiator functionInstantiator,
            PostOrderTreeTraversalAlgo traverseAlgo,
            PlanReadIds planReadIds,
            PlanHints planHints,
            CompilerTemporaries temporaries
    ) {
        this.scopes = scopes;
        this.bindingExpressions = bindingExpressions;
        this.characterStore = characterStore;
        this.emptySchema = emptySchema;
        this.planNodes = planNodes;
        this.planTables = planTables;
        this.syntheticNodes = new ObjectPool<>(ExpressionNode.FACTORY, 32, planNodes.minRetainedExpressions);
        this.windowSyntax = new ObjectPool<>(WindowExpression.FACTORY, 4, planNodes.minRetainedExpressions);
        this.functionSources = functionSources;
        this.expressionRewriter = expressionRewriter;
        this.functionInstantiator = functionInstantiator;
        this.tmpScope = temporaries.scope;
        this.tmpOuterColumns = temporaries.newIntList();
        this.planReadIds = planReadIds;
        this.planHints = planHints;
        this.functionFactoryCache = functionParser.getFunctionFactoryCache();
        this.functionBinder = new FunctionBinder(this, functionParser.getFunctionResolver(), subqueryCompiler, traverseAlgo, temporaries);
        this.selectOverrideMapRoom = new RetainedRoom(selectOverrides.capacity());
    }

    /**
     * Ends the statement: resets what its binding filled and ends the retention window of the function binder, see
     * {@link FunctionBinder#clear()}.
     */
    @Override
    public void clear() {
        reset(true);
    }

    /**
     * The model that holds the grouping of the query block: its source, unless that is a pivot, whose GROUP BY belongs
     * to the pivot. Its GROUP BY position is 0 without the keyword: the grouping sets of a SAMPLE BY have none.
     */
    static QueryModel groupingBlock(QueryModel model, QueryModel source) {
        return source.isPivot() ? model : source;
    }

    static SqlException groupingCallOutsideGroupingSets(ExpressionNode call) {
        return SqlException.$(call.position, "GROUPING() / GROUPING_ID() can only be used with GROUPING SETS, ROLLUP, or CUBE");
    }

    /**
     * True when the query block states its grouping: GROUP BY keys, or grouping sets, of which {@code ()} has no key.
     */
    static boolean hasBlockGrouping(QueryModel model, QueryModel source) {
        final QueryModel block = groupingBlock(model, source);
        return block.getGroupBy().size() > 0 || block.hasGroupingSets();
    }

    static boolean isGroupingCall(ExpressionNode node) {
        return node.type == ExpressionNode.FUNCTION && (SqlKeywords.isGroupingKeyword(node.token) || SqlKeywords.isGroupingIdKeyword(node.token));
    }

    /**
     * The first column reference of the expression in operand order, or null when it has none.
     */
    static ExpressionNode firstColumnReference(ExpressionNode expression) {
        if (expression == null || expression.type == ExpressionNode.LITERAL) {
            return expression;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            final ExpressionNode column = firstColumnReference(expression.operandAt(i));
            if (column != null) {
                return column;
            }
        }
        return null;
    }

    static int getColumnIndexQuiet(OutputSchema schema, CharSequence name) {
        return getColumnIndexQuiet(schema, name, 0, name.length());
    }

    static int getColumnIndexQuiet(OutputSchema schema, CharSequence name, int lo, int hi) {
        final int index = schema.getColumnIndexQuiet(name, lo, hi);
        return index >= 0 || !SqlUtil.isQuoteProtectedAlias(name, lo, hi)
                ? index : schema.getColumnIndexQuiet(name, lo + 1, hi - 1);
    }

    static boolean hasColumnReference(ExpressionNode expression) {
        return firstColumnReference(expression) != null;
    }

    static boolean hasSubQuery(ExpressionNode expression) {
        if (expression == null) {
            return false;
        }
        if (expression.type == ExpressionNode.QUERY) {
            return true;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (hasSubQuery(expression.operandAt(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the spelling names {@code name}, as written or, where it keeps the quotes SqlParser keeps around a name
     * that holds a dot or an operator token, within them, see {@link SqlUtil#isQuoteProtectedAlias(CharSequence)}.
     */
    static boolean isNameSpelling(CharSequence spelling, CharSequence name) {
        return Chars.equalsIgnoreCase(spelling, name)
                || SqlUtil.isQuoteProtectedAlias(spelling) && Chars.equalsIgnoreCase(name, spelling, 1, spelling.length() - 1);
    }

    static boolean isSameColumn(ExpressionNode left, ExpressionNode right, OutputSchema input, QueryModel source) {
        final int index = FunctionBinder.findColumn(left, input, sourceAlias(source));
        return index >= 0 && index == FunctionBinder.findColumn(right, input, sourceAlias(source));
    }

    static boolean isWildcardColumn(ExpressionNode expression, OutputSchema input, int index, CharSequence inputAlias) {
        if (!input.isVisible(index)) {
            return false;
        }
        final int dot = Chars.indexOfLastUnquoted(expression.token, '.');
        if (dot < 0) {
            return true;
        }
        final CharSequence qualifier = input.hasColumnQualifiers() ? input.getColumnQualifier(index) : inputAlias;
        return QualifiedNames.qualifierEqualsIgnoreCase(expression.token, dot, qualifier);
    }

    /**
     * The error of a WHERE or ON conjunct that binds to a value of a type other than BOOLEAN: the type mismatch of
     * the conjunction when other conjuncts of its WHERE clause or ON condition join the same filter, otherwise
     * "boolean expression expected". Resolving a qualified column to its table never changes the offending
     * token's source position.
     */
    static SqlException nonBooleanConjunct(int type, int position, boolean isFilterShared) {
        return isFilterShared
                ? SqlException.$(position, "expression type mismatch, expected: BOOLEAN, actual: ").put(ColumnType.nameOf(type))
                : SqlException.$(position, "boolean expression expected");
    }

    static SqlException orderNotSelected(ExpressionNode order) {
        return SqlException.$(order.position, "ORDER BY expressions must appear in select list. Invalid column: ").put(order.token);
    }

    /**
     * The name SqlParser gives a select column without an alias, which the names of the columns the binder adds for
     * an expression follow: the expression's token after its last unquoted dot. The token of a quoted literal holds no
     * quotes, so the literal {@code "a.b"} names its column {@code b}, while it may spell the column {@code a.b}, see
     * {@link #unqualified}.
     */
    static CharSequence parsedColumnName(CharSequence token) {
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        return dot < 0 ? token : token.subSequence(dot + 1, token.length());
    }

    static CharSequence sourceAlias(QueryModel source) {
        final ExpressionNode name = source.getAlias() == null ? source.getTableNameExpr() : source.getAlias();
        return name == null ? null : GenericLexer.unquote(name.token);
    }

    /**
     * The name of the column a literal spells, without its table qualifier, see {@link FunctionBinder#qualifierEnd}: a
     * quoted name with dots that names a column of {@code columns} in full keeps the whole name, as
     * {@link SqlBinder#nameWholeQuotedColumns} names its select column, where SqlParser names it after its last dot.
     * The columns the binder adds for a literal take this name.
     */
    static CharSequence unqualified(ExpressionNode literal, @Nullable OutputSchema columns) {
        final int dot = FunctionBinder.qualifierEnd(literal, columns);
        return dot < 0 ? literal.token : literal.token.subSequence(dot + 1, literal.token.length());
    }

    /**
     * The scope expressions over a window input bind in: every input column, hidden ones included, except that a
     * column the name resolves to shadows a hidden column of its name, as a source column shadows a computed column
     * named after it.
     */
    static OutputSchema windowBindingScope(OutputSchema input, OutputSchema scope) {
        scope.clear();
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            scope.addColumnAs(input, i, input.getColumnId(i), input.getColumnName(i),
                    input.isVisible(i) || input.getColumnIndexQuiet(input.getColumnName(i)) < 0, input.getColumnQualifier(i));
        }
        scope.setTimestampIndex(input.getTimestampIndex());
        return scope;
    }

    /**
     * The type the overload of {@code count}, a call of one argument, reads an argument of {@code argumentType} at:
     * the type it declares for it, see {@link FunctionFactoryDescriptor#getArgTypeWithFlags}; a geohash or decimal
     * argument, which only a parameter of its family of any size takes, at its own type.
     */
    private static int argumentReadType(FunctionExpression count, int argumentType) {
        return ColumnType.isGeoHash(argumentType) || ColumnType.isDecimal(argumentType) ? argumentType
                : FunctionFactoryDescriptor.toTypeTag(count.getOverload().getArgTypeWithFlags(0));
    }

    /**
     * Records a key of the statement at {@code position}, the expression that computes it: GROUP BY, SAMPLE BY,
     * DISTINCT, PARTITION BY, a hash or temporal join and a set operation other than UNION ALL key their rows in a map.
     * A key of a type a map key cannot hold, see {@link RecordSinkFactory#isSupportedColumnType}, fails once the
     * statement has bound, see {@link #validateKeys}, so the binding error of any of its expressions comes first.
     */
    void addKey(int type, int position) {
        if (!RecordSinkFactory.isSupportedColumnType(type)) {
            unsupportedKeys.add(type);
            unsupportedKeys.add(position);
        }
    }

    void addProjection(ProjectPlan project, BoundExpression expression, OutputSchema nestedSchema, CharSequence requestedName, boolean isVisible) {
        project.getExpressions().add(expression);
        if (expression instanceof ColumnExpression column) {
            final OutputSchema input = project.getChild().getOutput();
            final int index = input.getColumnIndexById(column.getColumnId());
            project.getOutput().add(planNodes.nextColumnId(), createOutputName(requestedName), expression.getDataType(),
                    nestedSchema == null && index >= 0 ? input.getMetadata(index) : nestedSchema, isVisible);
            project.getOutput().setSymbolTableStatic(project.getOutput().getColumnCount() - 1, index >= 0 && input.isSymbolTableStatic(index));
            if (index >= 0 && input.isNameProtected(index) && Chars.equalsIgnoreCase(requestedName, input.getColumnName(index))) {
                project.getOutput().protectName(project.getOutput().getColumnCount() - 1);
            }
        } else {
            project.getOutput().add(planNodes.nextColumnId(), createOutputName(requestedName), expression.getDataType(), nestedSchema, isVisible);
        }
    }

    /**
     * Records the object a table-name function names, such as {@code t} in {@code table_columns('t')}: a reader of a
     * view that calls it reads the metadata of that object through the view.
     */
    void addTableNameFunctionObject(ExpressionNode call) {
        if (functionFactoryCache.isTableNameFunction(call.token) && call.paramCount == 1 && call.rhs.type == ExpressionNode.CONSTANT) {
            addNamedObject(GenericLexer.unquote(call.rhs.token));
        }
    }

    /**
     * Records an object the statement names besides the tables it binds, see {@link #namedObjects}. Skips consumed
     * value sub-queries such as PIVOT IN, which run at compile time and leave the plan.
     */
    void addNamedObject(CharSequence name) {
        if (isViewDefinitionCompile && valueSubqueryDepth == 0) {
            namedObjects.add(Chars.toString(name));
        }
    }

    /**
     * Records the id of an output column the binder creates by expanding a wildcard of a SELECT list, see
     * {@link #wildcardColumnIds}. Skips consumed value sub-queries such as PIVOT IN.
     */
    void addWildcardColumn(int columnId) {
        if (isViewDefinitionCompile && valueSubqueryDepth == 0) {
            wildcardColumnIds.add(columnId);
        }
    }

    /**
     * Adds the column at {@code index} of {@code input} to the projection, as the expansion of a wildcard of a SELECT
     * list, see {@link #wildcardColumnIds}.
     */
    void addWildcardProjection(ProjectPlan project, OutputSchema input, int index, int position) {
        addProjection(project, input, index, input.getColumnName(index), position, true);
        addWildcardColumn(project.getOutput().getColumnId(project.getOutput().getColumnCount() - 1));
    }

    void addProjection(ProjectPlan project, OutputSchema input, int index, CharSequence requestedName, int position, boolean isSourceAliasReusable) {
        addProjection(project, planNodes.columns.next().of(input.getColumnId(index), input.getColumnType(index), position), input.getMetadata(index), requestedName, true);
        final int outputIndex = project.getExpressions().size() - 1;
        inheritTimestampBinding(input.getColumnId(index), project.getOutput().getColumnId(outputIndex));
        final BindScope scope = scopes.current();
        int aliasIndex = scope.sourceProjectionIndexes.getQuick(index);
        if (aliasIndex < 0 || !isSourceAliasReusable) {
            aliasIndex = outputIndex;
            scope.sourceProjectionIndexes.setQuick(index, aliasIndex);
        }
        scope.projectionAliasIndexes.add(aliasIndex);
    }

    /**
     * An aggregate over the rows of {@code input}. Over a HORIZON JOIN it is the join's consumer, which the generator
     * fuses with the join.
     */
    AggregatePlan aggregate(LogicalPlan input, int position) {
        if (input instanceof HorizonJoinPlan horizon) {
            horizon.setConsumer(HorizonJoinPlan.Consumer.AGGREGATE);
        }
        return planNodes.aggregates.next().of(input, position);
    }

    /**
     * A binary operator or two-argument call node over the operands, which binding builds where the query spells
     * none.
     */
    ExpressionNode binaryNode(int type, CharSequence token, int precedence, ExpressionNode lhs, ExpressionNode rhs, int position) {
        final ExpressionNode node = bindingExpressions.next().of(type, token, precedence, position);
        node.paramCount = 2;
        node.isImplicitConjunction = node.isAnd();
        node.lhs = lhs;
        node.rhs = rhs;
        return node;
    }

    int bindColumnIndex(ExpressionNode expression, OutputSchema metadata, QueryModel source) throws SqlException {
        return bindColumnIndex(expression, metadata, sourceAlias(source));
    }

    int bindColumnIndex(ExpressionNode expression, OutputSchema metadata, CharSequence scopeAlias) throws SqlException {
        if (expression.type != ExpressionNode.LITERAL) {
            throw new IllegalStateException("column reference is not a literal");
        }
        return FunctionBinder.resolveColumn(expression, metadata, scopeAlias);
    }

    BoundExpression combineConjunction(@Nullable BoundExpression left, @Nullable BoundExpression right, int position)
            throws SqlException {
        final BoundExpression combined = expressionRewriter.combineConjunction(left, right, position);
        if (left != null && combined != left && !(combined instanceof FunctionExpression)) {
            functionBinder.recordFoldedReferences(left);
        }
        if (right != null && combined != right && !(combined instanceof FunctionExpression)) {
            functionBinder.recordFoldedReferences(right);
        }
        return combined;
    }

    /**
     * The conjunction of the predicates, either of which may be absent, at the position of the right one.
     */
    ExpressionNode combinePredicates(ExpressionNode left, ExpressionNode right) {
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        return binaryNode(ExpressionNode.OPERATION, "and", 0, left, right, right.position);
    }

    /**
     * The conjunction of the predicates of the list, in its order, at the position of the last one; null for an empty
     * list. It nests logarithmically deep in the number of predicates, so that the recursive walkers of the syntax tree
     * stay within the thread stack: up to {@link #MAX_PREDICATE_CHAIN} predicates chain, and more split in halves.
     */
    @Nullable ExpressionNode combinePredicates(ObjList<ExpressionNode> predicates, int precedence) {
        return predicates.size() == 0 ? null : combinePredicates(predicates, 0, predicates.size(), precedence);
    }

    void copyTimestampScope(OutputSchema output) {
        final BindScope scope = scopes.current();
        final IntHashSet intrinsicTimestampColumnIds = scope.intrinsicTimestampColumnIds;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int id = output.getColumnId(i);
            if (intrinsicTimestampColumnIds.contains(id)) {
                scope.joinNativeTimestampIds.add(id);
            }
        }
    }

    CharSequence createOutputName(CharSequence requestedName) {
        final BindScope scope = scopes.current();
        return createOutputName(requestedName, scope.aliases, scope.aliasSequences);
    }

    CharSequence createOutputName(CharSequence requestedName, LowerCaseCharSequenceHashSet aliases,
                                  LowerCaseCharSequenceIntHashMap aliasSequences) {
        if (Chars.indexOf(requestedName, '.') >= 0 && !SqlUtil.isQuoteProtectedAlias(requestedName)) {
            final CharacterStoreEntry quoted = characterStore.newEntry();
            quoted.put('"').put(requestedName).put('"');
            requestedName = quoted.toImmutable();
        }
        final CharSequence alias = SqlUtil.createColumnAlias(characterStore, requestedName, -1, aliases, aliasSequences, false);
        aliases.add(alias);
        if (SqlUtil.isQuoteProtectedAlias(alias)) {
            final CharacterStoreEntry name = characterStore.newEntry();
            name.put(alias, 1, alias.length() - 1);
            return name.toImmutable();
        }
        return alias;
    }

    /**
     * Designates the input's column at {@code index}. A declaration changes metadata and observes the input's order,
     * so a projection marks that boundary.
     */
    ProjectPlan declareTimestamp(LogicalPlan input, int index, int position) {
        final ProjectPlan project = identityProjection(input, position);
        project.getOutput().setTimestampIndex(index);
        project.markTimestampDeclaration();
        return project;
    }

    boolean hasAggregate(ExpressionNode expression) {
        if (expression == null) {
            return false;
        }
        if (isAggregate(expression)) {
            return true;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (hasAggregate(expression.operandAt(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the block aggregates: it groups, or a selected or ORDER BY expression holds an aggregate.
     */
    boolean hasAggregation(QueryModel model, QueryModel source) {
        // HAVING filters groups, so a block with HAVING aggregates even when nothing else in it does
        if (hasBlockGrouping(model, source) || groupingBlock(model, source).getHavingClause() != null) {
            return true;
        }
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            if (hasAggregate(selectAst(model, i))) {
                return true;
            }
        }
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            if (hasAggregate(source.getOrderBy().getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether an operator above the block's output binds the block's ORDER BY and LIMIT: the set operation of a
     * set-operation branch, or the SUBSAMPLE of the block.
     */
    boolean hasDeferredOrder(QueryModel source) {
        return isSetOperationBranch || source.getSubsample() != null;
    }

    /**
     * Projects every column of the input unchanged, under its own id and name, with the input's designated
     * timestamp.
     */
    ProjectPlan identityProjection(LogicalPlan input, int position) {
        final ProjectPlan project = planNodes.projects.next().of(input, position);
        final OutputSchema output = input.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            project.getExpressions().add(planNodes.columns.next().of(output.getColumnId(i), output.getColumnType(i), position));
        }
        project.getOutput().copyFrom(output);
        project.markImplied();
        return project;
    }

    void inheritTimestampBinding(int inputId, int outputId) {
        final BindScope scope = scopes.current();
        if (scope.intrinsicTimestampColumnIds.size() > 0 && scope.intrinsicTimestampColumnIds.contains(inputId)) {
            scope.intrinsicTimestampColumnIds.add(outputId);
        }
    }

    boolean isAggregate(ExpressionNode expression) {
        return expression != null && expression.type == ExpressionNode.FUNCTION
                && expression.windowExpression == null && functionFactoryCache.isGroupBy(expression.token);
    }

    /**
     * Whether {@code expression}, an aggregate outside a window that the block collected, counts every row of its
     * group, see {@link #isRowCount}: the block classifies each aggregate it collects.
     */
    boolean isCollectedRowCount(ExpressionNode expression) {
        if (expression.type != ExpressionNode.FUNCTION || expression.windowExpression != null || expression.hasAggregateFilter || expression.paramCount > 1) {
            return false;
        }
        final int index = rowCountIndex(expression);
        assert index > -1 : "a collected aggregate is classified as it is collected";
        return index > -1 && rowCountAnswers.get(index);
    }

    /**
     * Whether {@code call}, in a window or not, is a call of one argument that counts every row of its group or
     * window, as the call without arguments does, see {@link #classifyRowCount}.
     */
    boolean isConstantRowCount(ExpressionNode call, SqlExecutionContext executionContext) throws SqlException {
        return call.paramCount == 1 && classifyRowCount(call, executionContext);
    }

    boolean isCursorCall(ExpressionNode node) {
        return node != null && node.type == ExpressionNode.FUNCTION && functionFactoryCache.isCursor(node.token);
    }

    /**
     * Whether {@code expression}, outside a window, counts every row of its group, see {@link #classifyRowCount}.
     */
    boolean isRowCount(ExpressionNode expression, SqlExecutionContext executionContext) throws SqlException {
        return expression.windowExpression == null && classifyRowCount(expression, executionContext);
    }

    /**
     * Whether the query binding now is the statement's own, rather than a sub-query of an expression, which binds at a
     * depth of its own.
     */
    boolean isStatementQuery() {
        return scopes.depth() == 0;
    }

    /**
     * Keeps the rows of the input whose last column, a boolean the input computes to decide it, is true, and drops that
     * column.
     */
    ProjectPlan keepRows(LogicalPlan input, int position) {
        final OutputSchema output = input.getOutput();
        final int keepIndex = output.getColumnCount() - 1;
        final FilterPlan filter = planNodes.filters.next().of(input, planNodes.columns.next().of(output.getColumnId(keepIndex), ColumnType.BOOLEAN, position), position);
        final ProjectPlan project = identityProjection(filter, position);
        project.getExpressions().remove(keepIndex);
        project.getOutput().remove(keepIndex);
        return project;
    }

    /**
     * The number of keys recorded so far that a map key cannot hold, see {@link #addKey}: the mark from which
     * {@link #validateKeys} rejects the keys of a statement bound after it.
     */
    int keyMark() {
        return unsupportedKeys.size();
    }

    /**
     * A bare name of a select list that no column matches reads as a call to the zero-argument function of that name
     * in the SQL of a regular view inlined into the query, so that the view means the same wherever it is read. In the
     * query's own text it does only while the context allows it, and stays a column reference otherwise, which fails to
     * resolve. While {@link #isRejectingBareNoArgCalls} is set, such a name of the query's own text fails at once, with
     * the parentheses the call needs in the error. The sink records each bare name of the query's own text that reads
     * as a call.
     */
    void promoteNoArgFunctions(
            QueryModel model,
            OutputSchema scope,
            CharSequence alias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final boolean isOwnText = expandedViews.size() == 0;
        final boolean isRejecting = isOwnText && isRejectingBareNoArgCalls;
        if (isOwnText && !isRejecting && !executionContext.allowBareNoArgFunctionCalls()) {
            return;
        }
        SelectOverrides overrides = null;
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final ExpressionNode expression = selectAst(model, i);
            if (expression.type == ExpressionNode.LITERAL && !expression.isWildcard()
                    && FunctionBinder.findColumn(expression, scope, alias) == -1
                    && functionBinder.isNoArgCall(expression)) {
                if (isRejecting) {
                    throw SqlException.$(expression.position, expression.token).put(" is not a column; write ")
                            .put(expression.token).put("() to call the function");
                }
                if (overrides == null) {
                    overrides = selectOverrides(model);
                    overrides.ensureAsts(model);
                }
                final ExpressionNode promoted = bindingExpressions.next().of(
                        ExpressionNode.FUNCTION, expression.token, expression.precedence, expression.position
                );
                promoted.isQuoted = expression.isQuoted;
                overrides.asts.setQuick(i, promoted);
                recordBareNoArgCall(expression);
            }
        }
    }

    void recordBareNoArgCall(ExpressionNode expression) {
        if (expandedViews.size() == 0 && bareNoArgCallPositions != null) {
            bareNoArgCallNames.add(Chars.toString(expression.token));
            bareNoArgCallPositions.add(expression.position);
        }
    }

    /**
     * The alias set of {@code model}'s SELECT list, reflecting any binder-only column renames without mutating the
     * parser's {@link QueryModel#getAliasToColumnMap()}.
     */
    AbstractLowerCaseCharSequenceHashSet selectAliases(QueryModel model) {
        if (selectOverrideCount == 0) {
            return model.getAliasToColumnMap();
        }
        final SelectOverrides overrides = selectOverrides.get(model);
        return overrides != null && overrides.aliases.size() > 0 ? overrides.aliasSet : model.getAliasToColumnMap();
    }

    /**
     * The alias of SELECT column {@code index} in {@code model}, reflecting binder-only renames without mutating
     * {@link QueryColumn#getAlias()}.
     */
    CharSequence selectAlias(QueryModel model, int index) {
        if (selectOverrideCount > 0) {
            final SelectOverrides overrides = selectOverrides.get(model);
            if (overrides != null && overrides.aliases.size() > 0) {
                return overrides.aliases.getQuick(index);
            }
        }
        return model.getColumns().getQuick(index).getAlias();
    }

    /**
     * The AST of SELECT column {@code index} in {@code model}, reflecting bare no-arg function promotions without
     * mutating parser {@link ExpressionNode}s.
     */
    ExpressionNode selectAst(QueryModel model, int index) {
        if (selectOverrideCount == 0) {
            return model.getColumns().getQuick(index).getAst();
        }
        final SelectOverrides overrides = selectOverrides.get(model);
        return overrides != null && overrides.asts.size() > 0 ? overrides.asts.getQuick(index) : model.getColumns().getQuick(index).getAst();
    }

    /**
     * The name of SELECT column {@code index} in {@code model}, reflecting binder-only renames without mutating
     * {@link QueryColumn#getName()}.
     */
    CharSequence selectName(QueryModel model, int index) {
        final CharSequence alias = selectAlias(model, index);
        return alias != null ? alias : model.getColumns().getQuick(index).getAst().token;
    }

    /**
     * Resets what the binding of a statement filled without ending the retention window of the function binder, which
     * {@link #clear()} ends.
     */
    void reset() {
        reset(false);
    }

    /**
     * Resets what binding a stand-alone expression fills, the function binder's temporaries and the row-count
     * classifications, without ending the statement's retention window.
     */
    void resetExpressions() {
        functionBinder.reset();
        rowCountAnswers.clear();
        rowCountCalls.clear();
    }

    /**
     * Returns the largest room, in entries, that the map of the select overrides or a list or set of a pooled override
     * keeps.
     */
    @TestOnly
    int getSelectOverrideCapacity() {
        int capacity = selectOverrides.capacity();
        for (int i = 0, n = selectOverridePool.size(); i < n; i++) {
            capacity = Math.max(capacity, selectOverridePool.getQuick(i).capacity());
        }
        return capacity;
    }

    @TestOnly
    int getSelectOverridePoolSize() {
        return selectOverridePool.size();
    }

    SelectOverrides selectOverrides(QueryModel model) {
        SelectOverrides overrides = selectOverrides.get(model);
        if (overrides == null) {
            if (selectOverrideCount == selectOverridePool.size()) {
                selectOverridePool.add(new SelectOverrides());
            }
            overrides = selectOverridePool.getQuick(selectOverrideCount++);
            overrides.clear();
            selectOverrides.put(model, overrides);
        }
        return overrides;
    }

    /**
     * The name a join key shows for its column in a plan, {@code alias.name}, or {@code name} without an alias. Keys
     * hold column ids; nothing resolves this name again.
     */
    CharSequence qualifiedJoinName(CharSequence alias, CharSequence name) {
        if (alias == null) {
            return name;
        }
        final CharacterStoreEntry entry = characterStore.newEntry();
        entry.put(alias).put('.').put(name);
        return entry.toImmutable();
    }

    /**
     * Carries the designated timestamp of the source under column projections, filters and limits that leave it out,
     * as a hidden column, so that a temporal join or SAMPLE BY over them keeps its time.
     */
    void retainImplicitTimestamp(LogicalPlan plan) {
        if (plan.getOutput().getTimestampIndex() >= 0) {
            return;
        }
        if (plan instanceof ProjectPlan project) {
            if (!LogicalPlans.isColumnReferenceProjection(project)
                    || project.getChild() instanceof HorizonJoinPlan) {
                return;
            }
            retainImplicitTimestamp(project.getChild());
            final OutputSchema input = project.getChild().getOutput();
            final int timestampIndex = input.getTimestampIndex();
            if (timestampIndex >= 0) {
                final int columnId = planNodes.nextColumnId();
                project.getExpressions().add(planNodes.columns.next().of(input.getColumnId(timestampIndex),
                        input.getColumnType(timestampIndex), project.getPosition()));
                // An implicit timestamp belongs to the record layout, never the
                // enclosing query's SQL name scope or wildcard expansion.
                project.getOutput().add(columnId, "", input.getColumnType(timestampIndex), input.getMetadata(timestampIndex), false);
                project.getOutput().setTimestampIndex(project.getOutput().getColumnCount() - 1);
                inheritTimestampBinding(input.getColumnId(timestampIndex), columnId);
            }
        } else if (plan instanceof FilterPlan || plan instanceof LimitPlan) {
            retainImplicitTimestamp(plan.inputAt(0));
            ((ForwardingPlan) plan).deriveOutput();
        }
        // Other operators establish their own ordering or equality contract.
        // In particular, never enlarge a DISTINCT or set-operation tuple.
    }

    /**
     * The call without arguments in place of {@code expression}, an aggregate of one argument that counts every row,
     * which counts the same rows, see {@link #isConstantRowCount}; any other expression as it is. The parser's
     * expression stays unchanged.
     */
    ExpressionNode rowCountCall(ExpressionNode expression, SqlExecutionContext executionContext) throws SqlException {
        if (expression.windowExpression != null || !isConstantRowCount(expression, executionContext)) {
            return expression;
        }
        return bindingExpressions.next().of(ExpressionNode.FUNCTION, expression.token, expression.precedence, expression.position);
    }

    BindScope scope() {
        return scopes.current();
    }

    BindScopeStack scopes() {
        return scopes;
    }

    void stopTimestampIntrinsics(OutputSchema output) {
        final BindScope scope = scopes.current();
        if (scope.intrinsicTimestampColumnIds.size() == 0) {
            return;
        }
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            scope.intrinsicTimestampColumnIds.remove(output.getColumnId(i));
        }
    }

    /**
     * Ends the statement of the select overrides. The pool keeps as many overrides as its recent statements took, see
     * {@link RetainedCapacity}, and at least {@link #MIN_RETAINED_SELECT_OVERRIDES}; the map of the overrides and the
     * lists and set of each override keep the room their recent statements grew them to. Runs after {@link #clear()}.
     */
    void trimSelectOverrides() {
        final int retained = retainedSelectOverrides.endUse(peakSelectOverrideCount);
        peakSelectOverrideCount = 0;
        if (selectOverridePool.size() > retained) {
            selectOverridePool.remove(retained, selectOverridePool.size() - 1);
        }
        for (int i = 0, n = selectOverridePool.size(); i < n; i++) {
            selectOverridePool.getQuick(i).trim();
        }
        selectOverrideMapRoom.clearAndTrim(selectOverrides);
    }

    /**
     * Rejects the first key recorded from {@code mark} on that a map key cannot hold, see {@link #addKey}, at the
     * expression that computes it. Runs once the statement those keys belong to has bound.
     */
    void validateKeys(int mark) throws SqlException {
        if (unsupportedKeys.size() > mark) {
            throw SqlException.$(unsupportedKeys.getQuick(mark + 1), "key type is not supported: ").put(ColumnType.nameOf(unsupportedKeys.getQuick(mark)));
        }
    }

    void validateWildcard(ExpressionNode expression, OutputSchema input, QueryModel source) throws SqlException {
        final int dot = Chars.indexOfLastUnquoted(expression.token, '.');
        if (dot < 0) {
            return;
        }
        if (QualifiedNames.hasColumnQualifier(input, expression.token, dot)) {
            return;
        }
        // A valid source can expose no columns, so the output schema alone cannot prove absence.
        for (int i = 0, n = source.getJoinModels().size(); i < n; i++) {
            if (QualifiedNames.qualifierEqualsIgnoreCase(expression.token, dot, sourceAlias(source.getJoinModels().getQuick(i)))) {
                return;
            }
        }
        throw SqlException.$(expression.position, "invalid table alias");
    }

    int wildcardExpansionCount(ExpressionNode expression, OutputSchema input, QueryModel source) {
        int count = 0;
        final CharSequence inputAlias = sourceAlias(source);
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            if (isWildcardColumn(expression, input, i, inputAlias)) {
                count++;
            }
        }
        return count;
    }

    OutputSchema windowBindingScope(OutputSchema input) {
        return windowBindingScope(input, scopes.current().window().bindingSchema);
    }

    /**
     * Binds {@code call}, a window call over no columns, in the window of every row, see
     * {@link SqlExecutionContext#configureWindowOverEveryRow}: its overload, as the resolver selects it, is the same in
     * any window.
     */
    private FunctionExpression bindOverAllRows(ExpressionNode call, SqlExecutionContext executionContext) throws SqlException {
        assert executionContext.getWindowContext().isEmpty() : "a window call classifies outside the binding of a window";
        executionContext.configureWindowOverEveryRow();
        try {
            return functionBinder.bindWindow(call, emptySchema, null, executionContext);
        } finally {
            executionContext.clearWindowContext();
        }
    }

    /**
     * Classifies {@code call}, in a window or not, once in a compile: it counts every row of its group or window when
     * the overload that the call binds to counts the rows in which no argument is NULL, see
     * {@link FunctionFactory#isNonNullRowCount()}, and either takes no argument, see
     * {@link FunctionFactoryDescriptor#isRowCount()}, or receives a constant other than NULL, as the overload reads it
     * after any implicit conversion. A call that reads a column, a bind variable, a sub-query, an aggregate or a window
     * receives no constant. BOOLEAN, which no such overload takes, has no NULL, so a BOOLEAN constant counts every row
     * as a literal TRUE or FALSE always has. The call binds over no columns, and the binding is dropped again.
     */
    private boolean classifyRowCount(ExpressionNode call, SqlExecutionContext executionContext) throws SqlException {
        if (call == null || call.type != ExpressionNode.FUNCTION || call.hasAggregateFilter || call.paramCount > 1) {
            return false;
        }
        final int index = rowCountIndex(call);
        if (index > -1) {
            return rowCountAnswers.get(index);
        }
        boolean isRowCount = false;
        if (hasNonNullRowCountOverload(call.token) && isInputFree(call.rhs)) {
            final BoundExpression argument = call.paramCount == 0 ? null : functionBinder.bind(call.rhs, emptySchema, null, executionContext);
            if (argument != null && (!(argument instanceof ConstantExpression) || RequirementFact.firstAdministrative(argument) != null)) {
                isRowCount = false;
            } else if (argument != null && ColumnType.isBoolean(argument.getDataType())) {
                isRowCount = true;
            } else {
                final FunctionExpression count = call.windowExpression == null
                        ? bindRowCountAggregate(call, argument, executionContext)
                        : bindOverAllRows(call, executionContext);
                isRowCount = argument == null ? count.isRowCount() : isNonNullCount(count, executionContext);
            }
        }
        rowCountCalls.add(call);
        rowCountAnswers.add(isRowCount);
        return isRowCount;
    }

    private FunctionExpression bindRowCountAggregate(ExpressionNode call, @Nullable BoundExpression argument, SqlExecutionContext executionContext)
            throws SqlException {
        final ObjList<BoundExpression> arguments = functionBinder.getCallArguments();
        final int base = arguments.size();
        if (argument != null) {
            arguments.add(argument);
        }
        return (FunctionExpression) functionBinder.bindCall(call.token, call.position, base, emptySchema, executionContext);
    }

    /**
     * Whether an overload of {@code name} counts the rows in which no argument is NULL, see
     * {@link FunctionFactory#isNonNullRowCount()}; only a call of such a name can count every row.
     */
    private boolean hasNonNullRowCountOverload(CharSequence name) {
        final ObjList<FunctionFactoryDescriptor> overloads = functionFactoryCache.getOverloadList(name);
        for (int i = 0, n = overloads == null ? 0 : overloads.size(); i < n; i++) {
            if (overloads.getQuick(i).getFactory().isNonNullRowCount()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a count reads the constant it receives as NULL: the constant, folded to the type the bound overload reads
     * it at, see {@link #argumentReadType}, is NULL, as char 0 is once a text parameter reads it. A count read as not
     * counting every row still counts its rows itself, so the answer only ever errs toward counting them.
     */
    private boolean isCountedAsNull(FunctionExpression count, ConstantExpression argument, SqlExecutionContext executionContext)
            throws SqlException {
        final int type = argumentReadType(count, argument.getDataType());
        if (argument.isNull() || ColumnType.tagOf(type) == ColumnType.tagOf(argument.getDataType())) {
            return argument.isNull();
        }
        final int position = argument.getPosition();
        final BoundExpression folded = functionBinder.bindCall("cast", position, argument, planNodes.types.next().of(type, position),
                emptySchema, executionContext);
        return !(folded instanceof ConstantExpression constant) || constant.isNull();
    }

    /**
     * Whether {@code expression} binds over no columns: it reads no column, bind variable or sub-query, and computes
     * no aggregate or window, none of which binds to a constant.
     */
    private boolean isInputFree(ExpressionNode expression) {
        if (expression == null) {
            return true;
        }
        if (expression.type == ExpressionNode.LITERAL || expression.type == ExpressionNode.BIND_VARIABLE || expression.type == ExpressionNode.QUERY
                || expression.windowExpression != null || isAggregate(expression) || isCursorCall(expression)) {
            return false;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (!isInputFree(expression.operandAt(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code count}, a call of one argument, counts the rows in which its argument is not NULL, see
     * {@link FunctionFactory#isNonNullRowCount()}, and receives a constant other than NULL, see {@link #isCountedAsNull}.
     */
    private boolean isNonNullCount(FunctionExpression count, SqlExecutionContext executionContext) throws SqlException {
        return count.getOverload().getFactory().isNonNullRowCount() && count.argumentAt(0) instanceof ConstantExpression argument
                && !isCountedAsNull(count, argument, executionContext);
    }

    private void reset(boolean isEndOfStatement) {
        activeViewExpr = null;
        expandedViews.clear();
        valueSubqueryDepth = 0;
        if (isEndOfStatement) {
            functionBinder.clear();
            syntheticNodes.clear();
            windowSyntax.clear();
        } else {
            functionBinder.reset();
            syntheticNodes.rewind(0);
            windowSyntax.rewind(0);
        }
        namedObjects.clear();
        wildcardColumnIds.clear();
        rowCountAnswers.clear();
        rowCountCalls.clear();
        if (selectOverrideCount > 0) {
            for (int i = 0; i < selectOverrideCount; i++) {
                selectOverridePool.getQuick(i).clear();
            }
            selectOverrides.clear();
            peakSelectOverrideCount = Math.max(peakSelectOverrideCount, selectOverrideCount);
            selectOverrideCount = 0;
        }
        unsupportedKeys.clear();
        isSetOperationBranch = false;
    }

    private int rowCountIndex(ExpressionNode call) {
        for (int i = 0, n = rowCountCalls.size(); i < n; i++) {
            final ExpressionNode classified = rowCountCalls.getQuick(i);
            if (classified == call || (classified.windowExpression == null) == (call.windowExpression == null)
                    && ExpressionNode.compareNodesExact(classified, call)) {
                return i;
            }
        }
        return -1;
    }

    private ExpressionNode combinePredicates(ObjList<ExpressionNode> predicates, int lo, int hi, int precedence) {
        if (hi - lo > MAX_PREDICATE_CHAIN) {
            final int mid = (lo + hi) >>> 1;
            final ExpressionNode left = combinePredicates(predicates, lo, mid, precedence);
            final ExpressionNode right = combinePredicates(predicates, mid, hi, precedence);
            return binaryNode(ExpressionNode.OPERATION, "and", precedence, left, right, right.position);
        }
        ExpressionNode chain = predicates.getQuick(lo);
        for (int i = lo + 1; i < hi; i++) {
            final ExpressionNode predicate = predicates.getQuick(i);
            chain = binaryNode(ExpressionNode.OPERATION, "and", precedence, chain, predicate, predicate.position);
        }
        return chain;
    }

    static final class SelectOverrides implements Mutable {
        final LowerCaseCharSequenceHashSet aliasSet = new LowerCaseCharSequenceHashSet();
        final ObjList<CharSequence> aliases = new ObjList<>();
        final ObjList<ExpressionNode> asts = new ObjList<>();
        // the room each collection needed in the recent statements of the override, see trim()
        private final RetainedRoom aliasSetRoom = new RetainedRoom(aliasSet.capacity());
        private final RetainedRoom aliasesRoom = new RetainedRoom(aliases.capacity());
        private final RetainedRoom astsRoom = new RetainedRoom(asts.capacity());

        @Override
        public void clear() {
            aliasSet.clear();
            aliases.clear();
            asts.clear();
        }

        int capacity() {
            return Math.max(aliasSet.capacity(), Math.max(aliases.capacity(), asts.capacity()));
        }

        void ensureAliases(QueryModel model) {
            if (aliases.size() == 0) {
                final ObjList<QueryColumn> columns = model.getColumns();
                for (int i = 0, n = columns.size(); i < n; i++) {
                    final CharSequence alias = columns.getQuick(i).getAlias();
                    aliases.add(alias);
                    if (alias != null) {
                        aliasSet.add(alias);
                    }
                }
                final LowerCaseCharSequenceObjHashMap<QueryColumn> map = model.getAliasToColumnMap();
                for (int i = 0, n = map.getKeyCount(); i < n; i++) {
                    final CharSequence key = map.getKey(i);
                    if (key != null) {
                        aliasSet.add(key);
                    }
                }
            }
        }

        void ensureAsts(QueryModel model) {
            if (asts.size() == 0) {
                final ObjList<QueryColumn> columns = model.getColumns();
                for (int i = 0, n = columns.size(); i < n; i++) {
                    asts.add(columns.getQuick(i).getAst());
                }
            }
        }

        // Ends the statement of the emptied override: each collection keeps the room its recent statements grew it to.
        void trim() {
            aliasSetRoom.clearAndTrim(aliasSet);
            aliasesRoom.clearAndTrim(aliases);
            astsRoom.clearAndTrim(asts);
        }
    }
}
