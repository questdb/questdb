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
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedRoom;
import org.jetbrains.annotations.TestOnly;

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

    /**
     * Returns how many entries, and nodes of the segment tree over their depths, the depth limit has visited to
     * regroup chains of AND and OR operators, see {@link DepthLimit}.
     */
    @TestOnly
    public long getRegroupVisitCount() {
        return depthLimit.getVisitCount();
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
        argStack.push(depthLimit.push(node, operandDepth));
    }

    public ExpressionNode poll() {
        if (argStack.size() > argStackBottom) {
            depthLimit.release();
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

    /**
     * Ends a statement: resets the builder and trims the lists of its depth limit to the room recent statements
     * needed, see {@link DepthLimit#clear()}.
     */
    void clear() {
        reset();
        depthLimit.clear();
    }

    @TestOnly
    int getDepthLimitCapacity() {
        return depthLimit.getCapacity();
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

    void reset() {
        argStack.clear();
        depthLimit.reset();
        argStackBottom = 0;
        argStackBottomStack.clear();
        modelStack.clear();
        joinOnClauseDepth = 0;
    }

    void setMaxDepth(int maxDepth) {
        depthLimit.setMaxDepth(maxDepth);
    }

    int size() {
        return argStack.size() - argStackBottom;
    }

    private ExpressionNode pollArg() {
        if (argStack.size() > argStackBottom) {
            operandDepth = Math.max(operandDepth, depthLimit.popOperand());
            return argStack.poll();
        }
        return null;
    }

    /**
     * Computes the nesting depth of the nodes a tree builder builds, the number of operator and function nodes on the
     * longest path from a node down to a leaf, and rejects a node deeper than the maximum, so that the recursive
     * walkers of the expression tree, from the parser's own rewrites through binding, optimisation and code generation
     * to the functions the query runs, stay within the thread stack. A declaration names its value rather than nesting
     * it, so it nests as deep as its value.
     * <p>
     * A chain of AND or OR operators, the operands one of them joins directly or through nested nodes of the same
     * operator, that would nest past the maximum becomes a balanced tree of the same operands in the same order
     * instead: the limit pairs adjacent subtrees level by level, as {@link #findTooDeepOperator} walks them, and each
     * pair reuses the operator node that separates the two subtrees. Each operator is associative under three-valued
     * logic, so the tree computes the same value and evaluates its operands left to right, and its operators nest log2
     * of the operand count deep rather than as deep as the operand count. The limit rejects a pair that still nests
     * past the maximum at its operator.
     * <p>
     * The limit keeps a stack of items, one for each node on the stack of the tree builder, and a list of entries in
     * the order of the items: the item of a chain owns one entry for each operand of the chain, in order, and any
     * other item one entry, for itself. An operator joins the entries of its operands rather than collecting them
     * from the tree, and a segment tree over the depths of the entries gives the depth of the balanced tree of a chain
     * without building it, so a regroup costs time polylogarithmic in the length of its chain, whatever the depth of
     * its operands. The limit builds the balanced tree of a regrouped chain once, when the chain is complete: when a
     * node other than an operator of the chain takes the chain as an operand, or when the tree builder hands the chain
     * out, see {@link #release()} and {@link #seal()}. Until then the item of the chain records the depth its balanced
     * tree will have, which the operators that join the chain to more operands read, and the operator nodes keep the
     * operands the parser gave them.
     */
    static final class DepthLimit {
        private static final int ITEM_BASE = 1;
        private static final int ITEM_DEPTH = 0;
        private static final int ITEM_REGIONS = 3;
        private static final int ITEM_SIZE = 4;
        private static final int ITEM_START = 2;
        private static final int MIN_TREE_CAPACITY = 16;
        // the nesting depth of the operand of each entry
        private final IntList depths = new IntList();
        private final RetainedRoom depthsRoom = new RetainedRoom(depths.capacity());
        // for each item: its nesting depth, its first entry, which it may no longer use, the first entry of its
        // operands, and the index of its first region in regions
        private final IntList items = new IntList();
        private final RetainedRoom itemsRoom = new RetainedRoom(items.capacity());
        // the deepest depth of the entries under each node of a segment tree whose leaves are the entries
        private final IntList maxDepthTree = new IntList();
        private final RetainedRoom maxDepthTreeRoom = new RetainedRoom(maxDepthTree.capacity());
        // the operand of each entry
        private final ObjList<ExpressionNode> operands = new ObjList<>();
        private final RetainedRoom operandsRoom = new RetainedRoom(operands.capacity());
        // the operator that joins the operand of each entry to the operand of the next entry of its chain
        private final ObjList<ExpressionNode> operators = new ObjList<>();
        private final RetainedRoom operatorsRoom = new RetainedRoom(operators.capacity());
        // the trees checkTree() has yet to check: the root, then the sub-expressions of each window it finds
        private final ObjList<ExpressionNode> pendingTrees = new ObjList<>();
        private final RetainedRoom pendingTreesRoom = new RetainedRoom(pendingTrees.capacity());
        // the first entry and the entry past the last of each regrouped chain whose balanced tree is yet to be built,
        // in the order of the entries; the first entry of a chain whose tree is built reads -1
        private final IntList regions = new IntList();
        private final RetainedRoom regionsRoom = new RetainedRoom(regions.capacity());
        // the last entry of each complete subtree buildBalancedTree() has yet to join to the subtree after it
        private final IntList subtreeEnds = new IntList();
        // the number of operands of each of those subtrees
        private final IntList subtreeSizes = new IntList();
        // the roots of those subtrees
        private final ObjList<ExpressionNode> subtrees = new ObjList<>();
        private final PostOrderTreeTraversalAlgo.Visitor treeDepthVisitor = this::visitTreeDepth;
        // the nesting depth of each subtree a post-order traversal has visited and whose parent it has yet to visit
        private final IntList visitedDepths = new IntList();
        private final RetainedRoom visitedDepthsRoom = new RetainedRoom(visitedDepths.capacity());
        private int itemCount;
        private int maxDepth;
        // the items popOperand() has taken since the last push(), above itemCount
        private int poppedCount;
        // the entries whose depths the segment tree holds
        private int syncedEntryCount;
        // the leaves of the segment tree, 0 until a regroup of the current statement builds it
        private int treeCapacity;
        private long visitCount;

        DepthLimit(int maxDepth) {
            this.maxDepth = maxDepth;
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

        /**
         * Ends a statement: resets the limit, and trims each of its lists to the room recent statements needed, see
         * {@link RetainedRoom}. The caller ends one statement with one call, and calls {@link #reset()} between the
         * parses of a statement.
         */
        void clear() {
            reset();
            depthsRoom.clearAndTrim(depths);
            itemsRoom.clearAndTrim(items);
            maxDepthTreeRoom.clearAndTrim(maxDepthTree);
            operandsRoom.clearAndTrim(operands);
            operatorsRoom.clearAndTrim(operators);
            pendingTreesRoom.clearAndTrim(pendingTrees);
            regionsRoom.clearAndTrim(regions);
            visitedDepthsRoom.clearAndTrim(visitedDepths);
        }

        /**
         * Returns the largest room, in values, that a list of the limit keeps.
         */
        @TestOnly
        int getCapacity() {
            int capacity = Math.max(depths.capacity(), items.capacity());
            capacity = Math.max(capacity, maxDepthTree.capacity());
            capacity = Math.max(capacity, operands.capacity());
            capacity = Math.max(capacity, operators.capacity());
            capacity = Math.max(capacity, pendingTrees.capacity());
            capacity = Math.max(capacity, regions.capacity());
            return Math.max(capacity, visitedDepths.capacity());
        }

        @TestOnly
        long getVisitCount() {
            return visitCount;
        }

        /**
         * Takes the top item as an operand of the node the next {@link #push} pushes, and returns its nesting depth,
         * or -1 when the stack holds no item.
         */
        int popOperand() {
            if (itemCount == 0) {
                return -1;
            }
            poppedCount++;
            return items.getQuick(--itemCount * ITEM_SIZE + ITEM_DEPTH);
        }

        /**
         * Pushes an item for the node, given the depth of its deepest operand, or -1 for a node without operands, and
         * returns the node to build on: the node itself, or the root of the balanced tree its chain becomes. The node
         * takes as operands the items {@link #popOperand()} has taken since the last push. Rejects a node deeper than
         * the maximum at the node.
         */
        ExpressionNode push(ExpressionNode node, int operandDepth) throws SqlException {
            final int first = itemCount;
            final int operandCount = poppedCount;
            poppedCount = 0;
            if (operandCount == 2 && isChainOperator(node)) {
                return pushChainOperator(node, operandDepth, first);
            }
            if (operandCount > 0) {
                releaseItems(first);
            }
            final int depth = depthOf(node, operandDepth);
            final int entry = operands.size();
            addEntry(node, depth);
            pushItem(depth, entry, entry, regions.size());
            return node;
        }

        /**
         * Pops the top item, which the tree builder hands out, and builds the balanced trees of the regrouped chains
         * in it.
         */
        void release() {
            releaseItems(--itemCount);
        }

        /**
         * Empties the stack of items and the entries, between the parses of a statement.
         */
        void reset() {
            itemCount = 0;
            poppedCount = 0;
            items.clear();
            regions.clear();
            truncateEntries(0);
            treeCapacity = 0;
        }

        /**
         * Builds the balanced trees of the regrouped chains in the items on the stack, which a tree builder that hands
         * out its result without popping it leaves there.
         */
        void seal() {
            buildBalancedTrees(0, regions.size());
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
            return node.type == ExpressionNode.OPERATION && node.paramCount == 2
                    && Chars.equalsIgnoreCase(node.token, operator.token);
        }

        private static ExpressionNode join(ExpressionNode operator, ExpressionNode lhs, ExpressionNode rhs) {
            operator.lhs = lhs;
            operator.rhs = rhs;
            return operator;
        }

        private void addEntry(ExpressionNode operand, int depth) {
            operands.add(operand);
            operators.add(null);
            depths.add(depth);
        }

        /**
         * Returns the nesting depth of the balanced tree of the operands of the entries from {@code start}: the tree
         * joins, from the right, complete subtrees whose operand counts are the powers of two that sum to
         * {@code count}, in descending order, so the operator that joins each subtree to the subtrees after it nests
         * one level deeper than the operator that joins the subtree before it, and the last two subtrees sit equally
         * deep.
         */
        private int balancedDepth(int start, int count) {
            syncTree();
            final int lastSubtree = Integer.bitCount(count) - 1;
            int depth = 0;
            int end = start;
            int subtree = 0;
            for (int height = 31 - Integer.numberOfLeadingZeros(count); height >= 0; height--) {
                if ((count & (1 << height)) != 0) {
                    final int lo = end;
                    end += 1 << height;
                    depth = Math.max(depth, maxDepthOf(lo, end) + height + Math.min(++subtree, lastSubtree));
                }
            }
            return depth;
        }

        /**
         * Builds the balanced tree of the operands of the entries from {@code start} to {@code end}: it joins each
         * operand, in order, to the complete subtrees before it as long as they hold as many operands, and then the
         * complete subtrees it has left from the right, each pair with the operator that follows the left one.
         */
        private void buildBalancedTree(int start, int end) {
            subtrees.clear();
            subtreeEnds.clear();
            subtreeSizes.clear();
            for (int entry = start; entry < end; entry++) {
                ExpressionNode subtree = operands.getQuick(entry);
                int size = 1;
                int count = subtrees.size();
                while (count > 0 && subtreeSizes.getQuick(count - 1) == size) {
                    count--;
                    subtree = join(operators.getQuick(subtreeEnds.getQuick(count)), subtrees.getQuick(count), subtree);
                    size <<= 1;
                }
                subtrees.setPos(count);
                subtreeEnds.setPos(count);
                subtreeSizes.setPos(count);
                subtrees.add(subtree);
                subtreeEnds.add(entry);
                subtreeSizes.add(size);
            }
            ExpressionNode tree = subtrees.getLast();
            for (int i = subtrees.size() - 2; i > -1; i--) {
                tree = join(operators.getQuick(subtreeEnds.getQuick(i)), subtrees.getQuick(i), tree);
            }
            visitCount += end - start;
        }

        private void buildBalancedTrees(int fromRegion, int toRegion) {
            for (int i = fromRegion; i < toRegion; i += 2) {
                final int start = regions.getQuick(i);
                if (start > -1) {
                    buildBalancedTree(start, regions.getQuick(i + 1));
                    regions.setQuick(i, -1);
                }
            }
        }

        private int depthOf(ExpressionNode node, int operandDepth) throws SqlException {
            return isDeclaration(node) ? operandDepth : checkDepth(node.position, operandDepth, maxDepth);
        }

        /**
         * Makes the item below the top item, a chain of another operator, one operand of the chain the top item
         * joins: builds the balanced trees in the item and moves its entry to the last of its entries, next to the
         * entries of the top item.
         */
        private void detachBelow(int item, int nextItem, ExpressionNode root) {
            final int end = itemField(nextItem, ITEM_BASE);
            if (end - itemField(item, ITEM_START) > 1) {
                buildBalancedTrees(itemField(item, ITEM_REGIONS), itemField(nextItem, ITEM_REGIONS));
                setEntry(end - 1, root, itemField(item, ITEM_DEPTH));
                items.setQuick(item * ITEM_SIZE + ITEM_START, end - 1);
            }
        }

        /**
         * Makes the top item, a chain of another operator, one operand of the chain the item below it joins: builds
         * the balanced trees in the item and replaces its entries with one.
         */
        private void detachTop(int item, ExpressionNode root) {
            if (operands.size() - itemField(item, ITEM_START) > 1) {
                final int regionBase = itemField(item, ITEM_REGIONS);
                buildBalancedTrees(regionBase, regions.size());
                regions.setPos(regionBase);
                final int base = itemField(item, ITEM_BASE);
                truncateEntries(base);
                addEntry(root, itemField(item, ITEM_DEPTH));
                items.setQuick(item * ITEM_SIZE + ITEM_START, base);
            }
        }

        /**
         * Returns the operator of the first pair, level by level and from the left, that nests past the maximum in the
         * balanced tree of the operands of the entries from {@code start}: a level pairs the complete subtrees of the
         * level below, then the last of them with the subtree that holds the operands left over, when there are both.
         */
        private ExpressionNode findTooDeepOperator(int start, int count) {
            int remainderDepth = -1;
            for (int height = 1; 1 << (height - 1) < count; height++) {
                final int half = 1 << (height - 1);
                for (int lo = start, end = start + (count >> height << height); lo < end; lo += half << 1) {
                    if (maxDepthOf(lo, lo + (half << 1)) + height > maxDepth) {
                        return operators.getQuick(lo + half - 1);
                    }
                }
                final int halves = count >> (height - 1);
                if ((halves & 1) == 1) {
                    final int lo = start + (halves - 1) * half;
                    final int lastDepth = maxDepthOf(lo, lo + half) + height - 1;
                    if ((count & (half - 1)) == 0) {
                        remainderDepth = lastDepth;
                    } else {
                        remainderDepth = Math.max(lastDepth, remainderDepth) + 1;
                        if (remainderDepth > maxDepth) {
                            return operators.getQuick(lo + half - 1);
                        }
                    }
                }
            }
            throw new AssertionError("the balanced tree nests within the limit");
        }

        private int itemField(int item, int field) {
            return items.getQuick(item * ITEM_SIZE + field);
        }

        /**
         * Places the entries of the two items next to each other, moving those of the item with fewer entries over the
         * entries the items no longer use between them, joins them with the operator, and returns the first entry of
         * the joined chain.
         */
        private int joinEntries(int lhs, int rhs, ExpressionNode operator) {
            int lhsStart = itemField(lhs, ITEM_START);
            int lhsEnd = itemField(rhs, ITEM_BASE);
            final int rhsStart = itemField(rhs, ITEM_START);
            final int gap = rhsStart - lhsEnd;
            if (gap > 0) {
                final int rhsEnd = operands.size();
                if (lhsEnd - lhsStart <= rhsEnd - rhsStart) {
                    for (int entry = lhsEnd - 1; entry >= lhsStart; entry--) {
                        moveEntry(entry, entry + gap);
                    }
                    shiftRegions(itemField(lhs, ITEM_REGIONS), itemField(rhs, ITEM_REGIONS), gap);
                    lhsStart += gap;
                    lhsEnd += gap;
                } else {
                    for (int entry = rhsStart; entry < rhsEnd; entry++) {
                        moveEntry(entry, entry - gap);
                    }
                    shiftRegions(itemField(rhs, ITEM_REGIONS), regions.size(), -gap);
                    truncateEntries(rhsEnd - gap);
                }
            }
            operators.setQuick(lhsEnd - 1, operator);
            return lhsStart;
        }

        private int maxDepthOf(int lo, int hi) {
            int depth = -1;
            for (lo += treeCapacity, hi += treeCapacity; lo < hi; lo >>= 1, hi >>= 1) {
                if ((lo & 1) == 1) {
                    depth = Math.max(depth, maxDepthTree.getQuick(lo++));
                }
                if ((hi & 1) == 1) {
                    depth = Math.max(depth, maxDepthTree.getQuick(--hi));
                }
                visitCount++;
            }
            return depth;
        }

        private void moveEntry(int from, int to) {
            operators.setQuick(to, operators.getQuick(from));
            setEntry(to, operands.getQuick(from), depths.getQuick(from));
            visitCount++;
        }

        private int popVisitedDepth() {
            final int last = visitedDepths.size() - 1;
            final int depth = visitedDepths.getQuick(last);
            visitedDepths.setPos(last);
            return depth;
        }

        /**
         * Pushes the item of a chain operator: joins the entries of its operands, after reducing an operand that is a
         * chain of another operator to one entry, and regroups the chain when it would nest past the maximum.
         */
        private ExpressionNode pushChainOperator(ExpressionNode node, int operandDepth, int lhs) throws SqlException {
            final int rhs = lhs + 1;
            if (!isSameOperator(node.rhs, node)) {
                detachTop(rhs, node.rhs);
            }
            if (!isSameOperator(node.lhs, node)) {
                detachBelow(lhs, rhs, node.lhs);
            }
            final int base = itemField(lhs, ITEM_BASE);
            final int regionBase = itemField(lhs, ITEM_REGIONS);
            final int start = joinEntries(lhs, rhs, node);
            if (operandDepth < maxDepth) {
                pushItem(operandDepth + 1, base, start, regionBase);
                return node;
            }
            final int count = operands.size() - start;
            final int depth = balancedDepth(start, count);
            if (depth > maxDepth) {
                final int position = findTooDeepOperator(start, count).position;
                regions.setPos(regionBase);
                truncateEntries(base);
                items.setPos(lhs * ITEM_SIZE);
                throw SqlException.$(position, "expression is too deeply nested [max=").put(maxDepth).put(']');
            }
            regions.setPos(regionBase);
            regions.add(start);
            regions.add(start + count);
            pushItem(depth, base, start, regionBase);
            return operators.getQuick(start + Integer.highestOneBit(count - 1) - 1);
        }

        private void pushItem(int depth, int base, int start, int regionBase) {
            items.setPos(itemCount++ * ITEM_SIZE);
            items.add(depth);
            items.add(base);
            items.add(start);
            items.add(regionBase);
        }

        private void releaseItems(int first) {
            final int regionBase = itemField(first, ITEM_REGIONS);
            buildBalancedTrees(regionBase, regions.size());
            regions.setPos(regionBase);
            truncateEntries(itemField(first, ITEM_BASE));
            items.setPos(first * ITEM_SIZE);
        }

        private void setEntry(int entry, ExpressionNode operand, int depth) {
            operands.setQuick(entry, operand);
            depths.setQuick(entry, depth);
            if (entry < syncedEntryCount) {
                updateTree(entry);
            }
        }

        private void shiftRegions(int fromRegion, int toRegion, int delta) {
            for (int i = fromRegion; i < toRegion; i += 2) {
                final int start = regions.getQuick(i);
                if (start > -1) {
                    regions.setQuick(i, start + delta);
                    regions.setQuick(i + 1, regions.getQuick(i + 1) + delta);
                }
            }
        }

        /**
         * Brings the segment tree up to date with the depths of the entries, building it anew when the entries
         * outgrow it.
         */
        private void syncTree() {
            final int count = depths.size();
            if (count > treeCapacity) {
                treeCapacity = Math.max(MIN_TREE_CAPACITY, Numbers.ceilPow2(count));
                maxDepthTree.setPos(2 * treeCapacity);
                for (int i = 0; i < treeCapacity; i++) {
                    maxDepthTree.setQuick(treeCapacity + i, i < count ? depths.getQuick(i) : -1);
                }
                for (int node = treeCapacity - 1; node > 0; node--) {
                    updateTreeNode(node);
                }
                visitCount += 2L * treeCapacity;
            } else {
                for (int entry = syncedEntryCount; entry < count; entry++) {
                    updateTree(entry);
                }
            }
            syncedEntryCount = count;
        }

        private void truncateEntries(int count) {
            operands.setPos(count);
            operators.setPos(count);
            depths.setPos(count);
            syncedEntryCount = Math.min(syncedEntryCount, count);
        }

        private void updateTree(int entry) {
            int node = treeCapacity + entry;
            maxDepthTree.setQuick(node, depths.getQuick(entry));
            for (node >>= 1; node > 0; node >>= 1) {
                updateTreeNode(node);
                visitCount++;
            }
        }

        private void updateTreeNode(int node) {
            final int lhsDepth = maxDepthTree.getQuick(2 * node);
            maxDepthTree.setQuick(node, Math.max(lhsDepth, maxDepthTree.getQuick(2 * node + 1)));
        }

        /**
         * Pushes the depth of the node, from the depths of its operands, which the post-order traversal visited just
         * before it: the right-hand operand first, then the left-hand one or the arguments, as it descends.
         */
        private void visitOperandDepth(ExpressionNode node) throws SqlException {
            int operandDepth = -1;
            if (node.rhs != null) {
                operandDepth = popVisitedDepth();
            }
            if (node.paramCount < 3) {
                if (node.lhs != null) {
                    operandDepth = Math.max(operandDepth, popVisitedDepth());
                }
            } else {
                for (int i = 0; i < node.paramCount; i++) {
                    if (node.args.getQuick(i) != null) {
                        operandDepth = Math.max(operandDepth, popVisitedDepth());
                    }
                }
            }
            visitedDepths.add(depthOf(node, operandDepth));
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
