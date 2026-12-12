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
import io.questdb.std.IntStack;
import io.questdb.std.ObjList;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Builds expression trees from the nodes {@link ExpressionParser} emits in reverse Polish order, and rejects a node
 * that nests deeper than the configured maximum, see {@link #checkDepth}.
 */
public final class ExpressionTreeBuilder implements ExpressionParserListener {
    private final Deque<ExpressionNode> argStack = new ArrayDeque<>();
    private final IntStack argStackBottomStack = new IntStack();
    // the nesting depth of each node on argStack, see checkDepth()
    private final IntStack depthStack = new IntStack();
    private final Deque<QueryModel> modelStack = new ArrayDeque<>();
    // the trees checkTreeDepth() has yet to check: the root, then the sub-expressions of each window it finds
    private final ObjList<ExpressionNode> pendingTrees = new ObjList<>();
    // the nesting depth of each subtree checkTreeDepth() has visited and whose parent it has yet to visit
    private final IntStack treeDepthStack = new IntStack();
    private final PostOrderTreeTraversalAlgo.Visitor treeDepthVisitor = this::visitTreeDepth;
    // parseExpr() is reentrant; nested parses must not consume outer operands.
    private int argStackBottom;
    // > 0 while parsing a join ON clause, which may be a bare value list but not a sub-query.
    private int joinOnClauseDepth;
    private int maxDepth;
    private QueryModel model;
    // the deepest operand pollArg() has taken for the node onNode() builds
    private int operandDepth;

    public ExpressionTreeBuilder(int maxDepth) {
        this.maxDepth = maxDepth;
    }

    /**
     * Returns the nesting depth of the node at {@code position}, given the depth of its deepest operand, or -1 for a
     * node without operands: the number of operator and function nodes on the longest path from the node down to a
     * leaf. Rejects a node deeper than {@code maxDepth} at the node, so that the recursive walkers of the expression
     * tree, from the parser's own rewrites through binding, optimisation and code generation to the functions the
     * query runs, stay within the thread stack.
     */
    static int checkDepth(int position, int operandDepth, int maxDepth) throws SqlException {
        final int depth = operandDepth + 1;
        if (depth > maxDepth) {
            throw SqlException.$(position, "expression is too deeply nested [max=").put(maxDepth).put(']');
        }
        return depth;
    }

    private static boolean isDeclaration(ExpressionNode node) {
        return node.type == ExpressionNode.OPERATION && Chars.equals(node.token, ":=");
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

        operandDepth = node.paramCount == 0 ? -1 : 0;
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
        // a declaration names its value rather than nesting it
        depthStack.push(isDeclaration(node) ? operandDepth : checkDepth(node.position, operandDepth, maxDepth));
        argStack.push(node);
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
     * nests deeper than the maximum, see {@link #checkDepth}: the parser checks a tree it has rewritten after building
     * it, such as one where the values of declared variables replaced their references.
     */
    void checkTreeDepth(ExpressionNode root, PostOrderTreeTraversalAlgo traversalAlgo) throws SqlException {
        pendingTrees.clear();
        pendingTrees.add(root);
        for (int i = 0; i < pendingTrees.size(); i++) {
            final ExpressionNode tree = pendingTrees.getQuick(i);
            if (tree != null) {
                treeDepthStack.clear();
                traversalAlgo.traverse(tree, treeDepthVisitor);
            }
        }
        pendingTrees.clear();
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
        this.maxDepth = maxDepth;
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

    /**
     * Pops the depths of the operands of the node, which the post-order traversal visited just before it: the
     * right-hand operand first, then the left-hand one or the arguments, as it descends. The traversal does not
     * descend into the sub-expressions of a window, so the node queues them for checkTreeDepth() to check apart.
     */
    private void visitTreeDepth(ExpressionNode node) throws SqlException {
        int depth = -1;
        if (node.rhs != null) {
            depth = treeDepthStack.pop();
        }
        if (node.paramCount < 3) {
            if (node.lhs != null) {
                depth = Math.max(depth, treeDepthStack.pop());
            }
        } else {
            for (int i = 0; i < node.paramCount; i++) {
                if (node.args.getQuick(i) != null) {
                    depth = Math.max(depth, treeDepthStack.pop());
                }
            }
        }
        treeDepthStack.push(checkDepth(node.position, depth, maxDepth));
        final WindowExpression window = node.windowExpression;
        if (window != null) {
            pendingTrees.addAll(window.getPartitionBy());
            pendingTrees.addAll(window.getOrderBy());
            pendingTrees.add(window.getRowsLoExpr());
            pendingTrees.add(window.getRowsHiExpr());
        }
    }

    private ExpressionNode pollArg() {
        if (argStack.size() > argStackBottom) {
            operandDepth = Math.max(operandDepth, depthStack.pop());
            return argStack.poll();
        }
        return null;
    }
}
