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

import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.IntStack;
import io.questdb.std.ObjList;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Builds expression trees from the nodes {@link ExpressionParser} emits in reverse Polish order, and rejects a node
 * that nests deeper than the configured maximum, see {@link DepthLimit}.
 */
public final class ExpressionTreeBuilder implements ExpressionParserListener {
    private final Deque<ExpressionNode> argStack = new ArrayDeque<>();
    private final IntStack argStackBottomStack = new IntStack();
    private final DepthLimit depthLimit;
    // the nesting depth of each node on argStack, see DepthLimit
    private final IntStack depthStack = new IntStack();
    private final Deque<QueryModel> modelStack = new ArrayDeque<>();
    // parseExpr() is reentrant; nested parses must not consume outer operands.
    private int argStackBottom;
    // > 0 while parsing a join ON clause, which may be a bare value list but not a sub-query.
    private int joinOnClauseDepth;
    private QueryModel model;
    // the deepest operand pollArg() has taken for the node onNode() builds
    private int operandDepth;

    public ExpressionTreeBuilder(int maxDepth) {
        this.depthLimit = new DepthLimit(maxDepth);
    }

    @Override
    public boolean isValueListAllowed() {
        return joinOnClauseDepth > 0;
    }

    @Override
    public void onNode(ExpressionNode node) throws SqlException {

        if (node.type == ExpressionNode.QUERY && node.queryModel == null) {
            // this is a validation request
            if (model == null || joinOnClauseDepth > 0) {
                throw SqlException.$(node.position, "query is not allowed here");
            }
            return;
        }

        if (node.queryModel != null) {
            model.addExpressionModel(node);
        }

        operandDepth = -1;
        switch (node.paramCount) {
            case 0:
                break;
            case 1:
                node.rhs = pollArg();
                break;
            case 2:
                node.rhs = pollArg();
                node.lhs = pollArg();
                break;
            default:
                for (int i = 0; i < node.paramCount; i++) {
                    node.args.add(pollArg());
                }
                break;
        }
        argStack.push(depthLimit.push(node, operandDepth, depthStack));
    }

    public ExpressionNode poll() {
        if (argStack.size() > argStackBottom) {
            depthStack.pop();
            return argStack.poll();
        }
        return null;
    }

    /**
     * Rejects a node of the tree, or of the PARTITION BY, ORDER BY and frame bound expressions of a window in it, that
     * nests deeper than the maximum, see {@link DepthLimit}: the parser checks a tree it has rewritten after building
     * it, such as one where the values of declared variables replaced their references.
     */
    void checkTreeDepth(ExpressionNode root, PostOrderTreeTraversalAlgo traversalAlgo) throws SqlException {
        depthLimit.checkTree(root, traversalAlgo);
    }

    void popJoinOnClause() {
        argStackBottom = argStackBottomStack.notEmpty() ? argStackBottomStack.pop() : 0;
        if (joinOnClauseDepth > 0) {
            joinOnClauseDepth--;
        }
    }

    void popModel() {
        this.model = modelStack.poll();
        this.argStackBottom = argStackBottomStack.notEmpty() ? argStackBottomStack.pop() : 0;
    }

    // Brackets a join ON-clause parse: raises the arg-stack floor so the reentrant parse
    // cannot poll the enclosing expression's operands, allows a bare value list, and blocks
    // ON-clause sub-queries (unsupported) even when an outer model is in scope. Leaves the
    // current model in place.
    void pushJoinOnClause() {
        argStackBottomStack.push(argStackBottom);
        argStackBottom = argStack.size();
        joinOnClauseDepth++;
    }

    void pushModel(QueryModel model) {
        if (this.model != null) {
            modelStack.push(this.model);
        }
        argStackBottomStack.push(argStackBottom);
        argStackBottom = argStack.size();
        this.model = model;
    }

    void setMaxDepth(int maxDepth) {
        depthLimit.setMaxDepth(maxDepth);
    }

    void reset() {
        argStack.clear();
        depthStack.clear();
        argStackBottom = 0;
        argStackBottomStack.clear();
        modelStack.clear();
        joinOnClauseDepth = 0;
    }

    int size() {
        return argStack.size() - argStackBottom;
    }

    private ExpressionNode pollArg() {
        if (argStack.size() > argStackBottom) {
            operandDepth = Math.max(operandDepth, depthStack.pop());
            return argStack.poll();
        }
        return null;
    }

    /**
     * Computes the nesting depth of the nodes a tree builder builds, the number of operator and function nodes on the
     * longest path from a node down to a leaf, and rejects a node deeper than the maximum, so that the recursive
     * walkers of the expression tree, from the parser's own rewrites through binding, optimisation and code generation
     * to the functions the query runs, stay within the thread stack. A declaration names its value rather than nesting
     * it, so it nests as deep as its value. A chain of AND or OR operators that would nest past the maximum becomes a
     * balanced tree instead, see {@link #regroupChain}.
     */
    static final class DepthLimit {
        // the nesting depth of each subtree regroupChain() pairs, at the index of the subtree in chainOperands
        private final IntList chainDepths = new IntList();
        // the index of the last operand of each subtree regroupChain() pairs, at the index of the subtree in
        // chainOperands
        private final IntList chainEnds = new IntList();
        // the operands of the chain regroupChain() regroups, in order, and then the subtrees it pairs
        private final ObjList<ExpressionNode> chainOperands = new ObjList<>();
        // the operators of the chain regroupChain() regroups, each at the index of the operand to its left
        private final ObjList<ExpressionNode> chainOperators = new ObjList<>();
        // the operators regroupChain() has descended through and whose right-hand operand it has yet to take
        private final ObjList<ExpressionNode> chainSpine = new ObjList<>();
        private final PostOrderTreeTraversalAlgo operandTraversal = new PostOrderTreeTraversalAlgo();
        // the trees checkTree() has yet to check: the root, then the sub-expressions of each window it finds
        private final ObjList<ExpressionNode> pendingTrees = new ObjList<>();
        // the nesting depth of each subtree a post-order traversal has visited and whose parent it has yet to visit
        private final IntStack visitedDepths = new IntStack();
        private final PostOrderTreeTraversalAlgo.Visitor operandDepthVisitor = this::visitOperandDepth;
        private final PostOrderTreeTraversalAlgo.Visitor treeDepthVisitor = this::visitTreeDepth;
        private int maxDepth;
        // the nesting depth of the tree regroupChain() returns
        private int regroupedDepth;

        DepthLimit(int maxDepth) {
            this.maxDepth = maxDepth;
        }

        /**
         * Pushes on {@code depths} the nesting depth of the node, given the depth of its deepest operand, or -1 for a
         * node without operands, and returns the node to build on: the node itself, or the root of the balanced tree
         * its chain becomes. Rejects a node deeper than the maximum at the node.
         */
        ExpressionNode push(ExpressionNode node, int operandDepth, IntStack depths) throws SqlException {
            if (operandDepth >= maxDepth && isChainOperator(node)) {
                final ExpressionNode root = regroupChain(node);
                depths.push(regroupedDepth);
                return root;
            }
            depths.push(depthOf(node, operandDepth));
            return node;
        }

        void checkTree(ExpressionNode root, PostOrderTreeTraversalAlgo traversalAlgo) throws SqlException {
            pendingTrees.clear();
            pendingTrees.add(root);
            for (int i = 0; i < pendingTrees.size(); i++) {
                final ExpressionNode tree = pendingTrees.getQuick(i);
                if (tree != null) {
                    visitedDepths.clear();
                    traversalAlgo.traverse(tree, treeDepthVisitor);
                }
            }
            pendingTrees.clear();
        }

        void setMaxDepth(int maxDepth) {
            this.maxDepth = maxDepth;
        }

        private static int checkDepth(int position, int operandDepth, int maxDepth) throws SqlException {
            final int depth = operandDepth + 1;
            if (depth > maxDepth) {
                throw SqlException.$(position, "expression is too deeply nested [max=").put(maxDepth).put(']');
            }
            return depth;
        }

        private static boolean isChainOperator(ExpressionNode node) {
            return node.type == ExpressionNode.OPERATION && node.paramCount == 2
                    && (SqlKeywords.isAndKeyword(node.token) || SqlKeywords.isOrKeyword(node.token));
        }

        private static boolean isDeclaration(ExpressionNode node) {
            return node.type == ExpressionNode.OPERATION && Chars.equals(node.token, ":=");
        }

        private static boolean isSameOperator(ExpressionNode node, ExpressionNode operator) {
            return node.type == ExpressionNode.OPERATION && node.paramCount == 2 && Chars.equalsIgnoreCase(node.token, operator.token);
        }

        private int depthOf(ExpressionNode node, int operandDepth) throws SqlException {
            return isDeclaration(node) ? operandDepth : checkDepth(node.position, operandDepth, maxDepth);
        }

        private int depthOfTree(ExpressionNode root) throws SqlException {
            visitedDepths.clear();
            operandTraversal.traverse(root, operandDepthVisitor);
            return visitedDepths.pop();
        }

        /**
         * Regroups the chain of the AND or OR operator at {@code root}, the operands it joins directly or through
         * nested nodes of the same operator, into a balanced tree of the same operands in the same order, pairing
         * adjacent subtrees level by level: each operator is associative under three-valued logic, so the tree computes
         * the same value, and its operators nest log2 of the operand count deep rather than as deep as the operand
         * count. The tree reuses the operator nodes, each joining two subtrees that its token separates. Returns the
         * root of the tree, leaving its depth in {@link #regroupedDepth}, and rejects a node of the tree that still
         * nests past the maximum.
         */
        private ExpressionNode regroupChain(ExpressionNode root) throws SqlException {
            chainOperands.clear();
            chainOperators.clear();
            chainSpine.clear();
            ExpressionNode node = root;
            while (true) {
                while (isSameOperator(node, root)) {
                    chainSpine.add(node);
                    node = node.lhs;
                }
                chainOperands.add(node);
                final int spineSize = chainSpine.size();
                if (spineSize == 0) {
                    break;
                }
                final ExpressionNode operator = chainSpine.getQuick(spineSize - 1);
                chainSpine.setPos(spineSize - 1);
                chainOperators.add(operator);
                node = operator.rhs;
            }
            chainDepths.clear();
            chainEnds.clear();
            for (int i = 0, n = chainOperands.size(); i < n; i++) {
                chainDepths.add(depthOfTree(chainOperands.getQuick(i)));
                chainEnds.add(i);
            }
            int count = chainOperands.size();
            while (count > 1) {
                int paired = 0;
                for (int i = 0; i < count; i += 2, paired++) {
                    if (i + 1 < count) {
                        final ExpressionNode operator = chainOperators.getQuick(chainEnds.getQuick(i));
                        operator.lhs = chainOperands.getQuick(i);
                        operator.rhs = chainOperands.getQuick(i + 1);
                        chainOperands.setQuick(paired, operator);
                        chainDepths.setQuick(paired, checkDepth(operator.position, Math.max(chainDepths.getQuick(i), chainDepths.getQuick(i + 1)), maxDepth));
                        chainEnds.setQuick(paired, chainEnds.getQuick(i + 1));
                    } else {
                        chainOperands.setQuick(paired, chainOperands.getQuick(i));
                        chainDepths.setQuick(paired, chainDepths.getQuick(i));
                        chainEnds.setQuick(paired, chainEnds.getQuick(i));
                    }
                }
                count = paired;
            }
            regroupedDepth = chainDepths.getQuick(0);
            final ExpressionNode regrouped = chainOperands.getQuick(0);
            chainOperands.clear();
            chainOperators.clear();
            return regrouped;
        }

        /**
         * Pushes the depth of the node, from the depths of its operands, which the post-order traversal visited just
         * before it: the right-hand operand first, then the left-hand one or the arguments, as it descends.
         */
        private void visitOperandDepth(ExpressionNode node) throws SqlException {
            int operandDepth = -1;
            if (node.rhs != null) {
                operandDepth = visitedDepths.pop();
            }
            if (node.paramCount < 3) {
                if (node.lhs != null) {
                    operandDepth = Math.max(operandDepth, visitedDepths.pop());
                }
            } else {
                for (int i = 0; i < node.paramCount; i++) {
                    if (node.args.getQuick(i) != null) {
                        operandDepth = Math.max(operandDepth, visitedDepths.pop());
                    }
                }
            }
            visitedDepths.push(depthOf(node, operandDepth));
        }

        /**
         * The traversal does not descend into the sub-expressions of a window, so the node queues them for checkTree()
         * to check apart.
         */
        private void visitTreeDepth(ExpressionNode node) throws SqlException {
            visitOperandDepth(node);
            final WindowExpression window = node.windowExpression;
            if (window != null) {
                pendingTrees.addAll(window.getPartitionBy());
                pendingTrees.addAll(window.getOrderBy());
                pendingTrees.add(window.getRowsLoExpr());
                pendingTrees.add(window.getRowsHiExpr());
            }
        }
    }
}
