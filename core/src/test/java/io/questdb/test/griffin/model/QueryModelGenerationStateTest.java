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
package io.questdb.test.griffin.model;

import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.QueryModelGenerationState;
import io.questdb.griffin.model.QueryModelWrapper;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.ObjectPool;
import org.junit.Assert;
import org.junit.Test;

public class QueryModelGenerationStateTest {
    @Test
    public void testActiveSelfReentryAndLimitIdentityAcrossRepeatedRegions() {
        QueryModel parent = model();
        QueryModel child = model();
        ExpressionNode limit = node("1");
        parent.setNestedModel(new QueryModelWrapper().of(child, 1));
        parent.setLimit(limit, null);
        child.setLimitAdvice(limit, null);
        child.setWhereClause(limit);
        child.setPostJoinWhereClause(limit);
        QueryModelGenerationState state = new QueryModelGenerationState();
        ObjectPool<ExpressionNode> pool = pool();
        state.begin(parent, pool);
        Assert.assertNotSame(limit, child.getWhereClause());
        state.enterModel(parent);
        Assert.assertFalse(state.enterRegion(parent, pool));
        ExpressionNode retained = child.getWhereClause();
        retained.token = "consumed";
        for (int i = 0; i < 4; i++) {
            boolean hasEntered = state.enterRegion(child, pool);
            Assert.assertTrue(hasEntered);
            Assert.assertFalse(limit.implemented);
            Assert.assertSame(limit, parent.getLimitLo());
            Assert.assertSame(limit, child.getLimitAdviceLo());
            Assert.assertSame(child.getWhereClause(), child.getPostJoinWhereClause());
            Assert.assertEquals("1", child.getWhereClause().token);
            Assert.assertEquals("consumed", retained.token);
            Assert.assertNotSame(retained, child.getWhereClause());
            state.enterModel(child);
            ExpressionNode working = child.getWhereClause();
            Assert.assertFalse(state.enterRegion(child, pool));
            state.enterModel(child);
            state.exitModel(child);
            Assert.assertSame(working, child.getWhereClause());
            child.getLimitAdviceLo().implemented = true;
            Assert.assertTrue(parent.getLimitLo().implemented);
            state.exitModel(child);
            state.exitRegion(hasEntered);
        }
        state.exitModel(parent);
        state.clear();
        Assert.assertEquals(0, state.getRetainedNodeCount());
    }

    @Test
    public void testAllocationFailureDoesNotPublishCaptureAndAllowsFreshAttempt() {
        QueryModel model = model();
        model.setWhereClause(node("first"));
        QueryModelWrapper wrapper = new QueryModelWrapper().of(model, 1);
        QueryModelGenerationState state = new QueryModelGenerationState();
        OutOfMemoryError failure = new OutOfMemoryError("injected working-copy allocation");
        ObjectPool<ExpressionNode> failingPool = new ObjectPool<>(ExpressionNode.FACTORY, 1) {
            @Override
            public ExpressionNode next() {
                throw failure;
            }
        };
        try {
            state.begin(wrapper, failingPool);
            Assert.fail();
        } catch (OutOfMemoryError e) {
            Assert.assertSame(failure, e);
        }
        Assert.assertEquals(0, state.getRetainedNodeCount());
        model.setWhereClause(node("second"));
        state.begin(wrapper, pool());
        Assert.assertEquals("second", model.getWhereClause().token);
        state.clear();
        Assert.assertEquals(0, state.getRetainedNodeCount());
    }

    @Test
    public void testColumnSubQueryWithoutSampleByDoesNotSnapshotPredicates() throws Exception {
        // Only SAMPLE BY recompiles its columns; other column sub-queries must not trigger the snapshot.
        QueryModel root = model();
        QueryModel child = model();
        ExpressionNode predicate = node("predicate");
        child.setWhereClause(predicate);
        ExpressionNode query = node("query");
        query.queryModel = child;
        root.addBottomUpColumn(QueryColumn.FACTORY.newInstance().of("s", query));
        root.addTopDownColumn(QueryColumn.FACTORY.newInstance().of("t", query), "t");
        QueryModelGenerationState state = new QueryModelGenerationState();
        state.begin(root, pool());
        Assert.assertFalse(state.isReady());
        Assert.assertSame(predicate, child.getWhereClause());
        Assert.assertEquals(0, state.getWorkingCopyCount());
    }

    @Test
    public void testCompleteLogicalFieldsAndAttemptReuse() {
        QueryModel root = model();
        QueryModel child = model();
        root.setNestedModel(new QueryModelWrapper().of(child, 1));
        child.setWhereClause(node("where"));
        child.setBackupWhereClause(node("backup"));
        child.setConstWhereClause(node("const"));
        child.setPostJoinWhereClause(node("post"));
        child.setOuterJoinExpressionClause(node("outer"));
        child.addLatestBy(node("latest"));
        QueryModelGenerationState state = new QueryModelGenerationState();
        ObjectPool<ExpressionNode> pool = pool();
        state.begin(root, pool);
        for (int i = 0; i < 3; i++) {
            child.setWhereClause(null);
            child.setBackupWhereClause(null);
            child.setConstWhereClause(null);
            child.setPostJoinWhereClause(null);
            child.getOuterJoinExpressionClause().token = "stolen";
            child.getLatestBy().clear();
            child.setSkipped(true);
            boolean hasEntered = state.enterRegion(child, pool);
            Assert.assertEquals("where", child.getWhereClause().token);
            Assert.assertEquals("backup", child.getBackupWhereClause().token);
            Assert.assertEquals("const", child.getConstWhereClause().token);
            Assert.assertEquals("post", child.getPostJoinWhereClause().token);
            Assert.assertEquals("outer", child.getOuterJoinExpressionClause().token);
            Assert.assertEquals("latest", child.getLatestBy().getQuick(0).token);
            Assert.assertFalse(child.isSkipped());
            state.exitRegion(hasEntered);
        }
        state.clear();
        pool.clear();
        child.setWhereClause(node("new attempt"));
        state.begin(root, pool);
        Assert.assertEquals("new attempt", child.getWhereClause().token);
        state.clear();
    }

    @Test
    public void testNaryQueryEdgesSavedBeforePredicatesAreCleared() {
        QueryModel root = model();
        QueryModel scalar = model();
        QueryModel tail = model();
        root.setUnionModel(tail);
        ExpressionNode args = node("between");
        ExpressionNode query = node("query");
        query.queryModel = new QueryModelWrapper().of(scalar, 1);
        args.args.add(query);
        args.args.add(query);
        args.paramCount = 2;
        root.setWhereClause(args);
        scalar.setWhereClause(node("scalar"));
        tail.setWhereClause(node("tail"));
        QueryModelGenerationState state = new QueryModelGenerationState();
        ObjectPool<ExpressionNode> pool = pool();
        state.begin(root, pool);
        // Include the shared default SAMPLE BY ZERO_OFFSET expression once.
        Assert.assertEquals(8, state.getDiscoveryCount());
        Assert.assertEquals(8, state.getPreparationCount());
        Assert.assertEquals(4, state.getWorkingCopyCount());
        root.setWhereClause(null);
        scalar.setWhereClause(null);
        tail.setWhereClause(null);
        // Public nested generation can still find a model whose original expression vanished.
        Assert.assertTrue(state.enterRegion(scalar, pool));
        Assert.assertEquals("scalar", scalar.getWhereClause().token);
        state.exitRegion(true);
        Assert.assertTrue(state.enterRegion(tail, pool));
        Assert.assertEquals("tail", tail.getWhereClause().token);
        state.exitRegion(true);
        Assert.assertEquals(14, state.getPreparationCount());
        Assert.assertEquals(6, state.getWorkingCopyCount());
        state.clear();
    }

    @Test
    public void testNoSharingOnlyDiscoversWithoutReplacingPredicates() {
        QueryModel root = model();
        QueryModel child = model();
        root.setNestedModel(child);
        ExpressionNode predicate = node("true");
        root.setWhereClause(predicate);
        child.setWhereClause(predicate);
        QueryModelGenerationState state = new QueryModelGenerationState();
        state.begin(root, pool());
        Assert.assertEquals(4, state.getDiscoveryCount());
        Assert.assertEquals(0, state.getWorkingCopyCount());
        Assert.assertEquals(0, state.getPreparationCount());
        Assert.assertEquals(0, state.getRetainedNodeCount());
        Assert.assertSame(predicate, root.getWhereClause());
        Assert.assertSame(predicate, child.getWhereClause());
    }

    @Test
    public void testOverlappingRegionsCopyEachDistinctPredicateOncePerPreparation() {
        QueryModel root = model();
        QueryModel left = model();
        QueryModel right = model();
        QueryModel shared = model();
        root.setNestedModel(left);
        root.setUnionModel(right);
        left.setNestedModel(new QueryModelWrapper().of(shared, 1));
        right.setNestedModel(new QueryModelWrapper().of(shared, 2));
        ExpressionNode predicate = node("true");
        left.setWhereClause(predicate);
        right.setWhereClause(predicate);
        shared.setWhereClause(predicate);
        QueryModelGenerationState state = new QueryModelGenerationState();
        ObjectPool<ExpressionNode> pool = pool();
        state.begin(root, pool);
        Assert.assertEquals(6, state.getDiscoveryCount());
        Assert.assertEquals(1, state.getWorkingCopyCount());
        for (int i = 0; i < 5; i++) {
            Assert.assertTrue(state.enterRegion(left, pool));
            Assert.assertSame(left.getWhereClause(), shared.getWhereClause());
            state.exitRegion(true);
            Assert.assertTrue(state.enterRegion(right, pool));
            Assert.assertSame(right.getWhereClause(), shared.getWhereClause());
            state.exitRegion(true);
        }
        Assert.assertEquals(46, state.getPreparationCount());
        Assert.assertEquals(11, state.getWorkingCopyCount());
        state.clear();
    }

    @Test
    public void testSampleByColumnSubQueryRestoresPredicate() throws Exception {
        QueryModel root = model();
        root.setSampleBy(node("1h"));
        QueryModel bottomUpChild = model();
        ExpressionNode bottomUpPredicate = node("bu_predicate");
        bottomUpChild.setWhereClause(bottomUpPredicate);
        ExpressionNode bottomUpQuery = node("bu_query");
        bottomUpQuery.queryModel = bottomUpChild;
        ExpressionNode sum = node("sum");
        sum.rhs = bottomUpQuery;
        sum.paramCount = 1;
        root.addBottomUpColumn(QueryColumn.FACTORY.newInstance().of("s", sum));

        QueryModel topDownChild = model();
        ExpressionNode topDownPredicate = node("td_predicate");
        topDownChild.setWhereClause(topDownPredicate);
        ExpressionNode topDownQuery = node("td_query");
        topDownQuery.queryModel = topDownChild;
        root.addTopDownColumn(QueryColumn.FACTORY.newInstance().of("t", topDownQuery), "t");

        QueryModelGenerationState state = new QueryModelGenerationState();
        ObjectPool<ExpressionNode> pool = pool();
        state.begin(root, pool);
        Assert.assertTrue(state.isReady());
        Assert.assertNotSame(bottomUpPredicate, bottomUpChild.getWhereClause());
        Assert.assertNotSame(topDownPredicate, topDownChild.getWhereClause());
        state.enterModel(root);
        for (int i = 0; i < 2; i++) {
            bottomUpChild.setWhereClause(null);
            topDownChild.setWhereClause(null);
            Assert.assertTrue(state.enterRegion(bottomUpChild, pool));
            Assert.assertEquals("bu_predicate", bottomUpChild.getWhereClause().token);
            state.exitRegion(true);
            Assert.assertTrue(state.enterRegion(topDownChild, pool));
            Assert.assertEquals("td_predicate", topDownChild.getWhereClause().token);
            state.exitRegion(true);
        }
        state.exitModel(root);
        state.clear();
        Assert.assertEquals(0, state.getRetainedNodeCount());

        // Snapshot.captureModel() also traverses SAMPLE BY column sub-queries without discovery pending list.
        QueryModelGenerationState.Snapshot snapshot = QueryModelGenerationState.Snapshot.captureModel(root);
        Assert.assertNotNull(snapshot);
        bottomUpChild.setWhereClause(null);
        topDownChild.setWhereClause(null);
        snapshot.restore(pool);
        Assert.assertEquals("bu_predicate", bottomUpChild.getWhereClause().token);
        Assert.assertEquals("td_predicate", topDownChild.getWhereClause().token);
    }

    @Test
    public void testSampleByWithoutSubQueryDoesNotSnapshotPredicates() throws Exception {
        QueryModel root = model();
        root.setSampleBy(node("1h"));
        ExpressionNode predicate = node("predicate");
        root.setWhereClause(predicate);
        root.addBottomUpColumn(QueryColumn.FACTORY.newInstance().of("s", node("qty")));
        QueryModelGenerationState state = new QueryModelGenerationState();
        state.begin(root, pool());
        Assert.assertFalse(state.isReady());
        Assert.assertSame(predicate, root.getWhereClause());
        Assert.assertEquals(0, state.getWorkingCopyCount());
        Assert.assertEquals(0, state.getPreparationCount());
        Assert.assertEquals(0, state.getRetainedNodeCount());
    }

    @Test
    public void testSnapshotCapturesAndRestoresNestedSubQueriesLatestByAndLimitMarkers() {
        Assert.assertNull(QueryModelGenerationState.Snapshot.captureModel(null));
        Assert.assertNull(QueryModelGenerationState.Snapshot.captureSubQueries(null));
        Assert.assertNull(QueryModelGenerationState.Snapshot.captureSubQueries(node("plain")));

        QueryModel sub = model();
        QueryModel inner = model();
        QueryModel unionBranch = model();
        ExpressionNode limit = node("1");
        ExpressionNode innerLimit = node("2");
        sub.setLimit(limit, null);
        sub.setLimitAdvice(limit, null);
        sub.setUnionModel(unionBranch);
        sub.addLatestBy(node("sym"));
        sub.setPostJoinWhereClause(node("post"));
        sub.setBackupWhereClause(node("backup"));

        ExpressionNode innerQuery = node("inner_query");
        innerQuery.queryModel = inner;
        ExpressionNode subWhere = node("and");
        subWhere.lhs = node("v > 10");
        subWhere.rhs = innerQuery;
        subWhere.paramCount = 2;
        sub.setWhereClause(subWhere);

        inner.setWhereClause(node("inner_where"));
        inner.addLatestBy(node("inner_latest"));
        inner.setLimit(innerLimit, null);
        unionBranch.setWhereClause(node("union_where"));
        unionBranch.addLatestBy(node("union_latest"));

        // Host the sub-query inside an n-ary ExpressionNode.args slot (e.g. BETWEEN).
        ExpressionNode subQueryNode = node("sub_query");
        subQueryNode.queryModel = sub;
        ExpressionNode between = node("between");
        between.args.add(node("ts"));
        between.args.add(subQueryNode);
        between.args.add(node("hi"));
        between.paramCount = 3;

        QueryModelGenerationState.Snapshot snapshot = QueryModelGenerationState.Snapshot.captureSubQueries(between);
        Assert.assertNotNull(snapshot);

        // Simulate destructive codegen mutations across sub, inner, and unionBranch.
        sub.setWhereClause(null);
        sub.setBackupWhereClause(node("clobbered"));
        sub.setPostJoinWhereClause(null);
        sub.getLatestBy().clear();
        sub.setSkipped(true);
        limit.implemented = true;

        inner.setWhereClause(null);
        inner.getLatestBy().clear();
        innerLimit.implemented = true;

        unionBranch.setWhereClause(null);
        unionBranch.getLatestBy().clear();

        ObjectPool<ExpressionNode> pool = pool();
        snapshot.restore(pool);

        Assert.assertEquals("and", sub.getWhereClause().token);
        Assert.assertEquals("v > 10", sub.getWhereClause().lhs.token);
        Assert.assertSame(inner, sub.getWhereClause().rhs.queryModel);
        Assert.assertEquals("backup", sub.getBackupWhereClause().token);
        Assert.assertEquals("post", sub.getPostJoinWhereClause().token);
        Assert.assertEquals(1, sub.getLatestBy().size());
        Assert.assertEquals("sym", sub.getLatestBy().getQuick(0).token);
        Assert.assertFalse(sub.isSkipped());
        Assert.assertFalse(limit.implemented);
        Assert.assertSame(limit, sub.getLimitLo());
        Assert.assertSame(limit, sub.getLimitAdviceLo());

        Assert.assertEquals("inner_where", inner.getWhereClause().token);
        Assert.assertEquals(1, inner.getLatestBy().size());
        Assert.assertEquals("inner_latest", inner.getLatestBy().getQuick(0).token);
        Assert.assertFalse(innerLimit.implemented);

        Assert.assertEquals("union_where", unionBranch.getWhereClause().token);
        Assert.assertEquals(1, unionBranch.getLatestBy().size());
        Assert.assertEquals("union_latest", unionBranch.getLatestBy().getQuick(0).token);
    }

    @Test
    public void testUnionBranchRestoresNestedUnionsWithoutTouchingFollowingBranch() {
        QueryModel parent = model();
        QueryModel branch = model();
        QueryModel nested = model();
        QueryModel nestedTail = model();
        QueryModel following = model();
        QueryModelWrapper wrapper = new QueryModelWrapper().of(branch, 1);
        parent.setNestedModel(wrapper);
        branch.setNestedModel(nested);
        branch.setUnionModel(following);
        nested.setUnionModel(nestedTail);
        branch.setWhereClause(node("branch"));
        nested.setWhereClause(node("nested"));
        nestedTail.setWhereClause(node("nested tail"));
        following.setWhereClause(node("following"));
        ExpressionNode limit = node("1");
        ExpressionNode followingLimit = node("2");
        branch.setLimit(limit, null);
        nested.setLimitAdvice(limit, null);
        following.setLimit(followingLimit, null);
        QueryModelGenerationState state = new QueryModelGenerationState();
        ObjectPool<ExpressionNode> pool = pool();
        state.begin(parent, pool);
        for (int i = 0; i < 3; i++) {
            branch.setWhereClause(null);
            nested.setWhereClause(null);
            nestedTail.setWhereClause(null);
            following.setWhereClause(null);
            limit.implemented = followingLimit.implemented = true;
            Assert.assertTrue(state.enterUnionBranch(wrapper, pool));
            Assert.assertEquals("branch", branch.getWhereClause().token);
            Assert.assertEquals("nested", nested.getWhereClause().token);
            Assert.assertEquals("nested tail", nestedTail.getWhereClause().token);
            Assert.assertNull(following.getWhereClause());
            Assert.assertFalse(limit.implemented);
            Assert.assertTrue(followingLimit.implemented);
            Assert.assertSame(limit, branch.getLimitLo());
            Assert.assertSame(limit, nested.getLimitAdviceLo());
            Assert.assertFalse(state.enterRegion(branch, pool));
            Assert.assertFalse(state.enterUnionBranch(branch, pool));
            state.enterModel(branch);
            state.exitRegion(true);
            Assert.assertFalse(state.enterUnionBranch(branch, pool));
            state.exitModel(branch);

            // Full-region regeneration must still restore the following branch.
            ExpressionNode retained = branch.getWhereClause();
            retained.token = "consumed";
            Assert.assertTrue(state.enterRegion(branch, pool));
            Assert.assertEquals("branch", branch.getWhereClause().token);
            Assert.assertEquals("following", following.getWhereClause().token);
            Assert.assertFalse(followingLimit.implemented);
            Assert.assertEquals("consumed", retained.token);
            Assert.assertNotSame(retained, branch.getWhereClause());
            state.exitRegion(true);
        }
        state.clear();
        Assert.assertEquals(0, state.getRetainedNodeCount());
    }

    @Test
    public void testUnionBranchRetainsOtherEdgesToSameDelegate() {
        QueryModel parent = model();
        QueryModel branch = model();
        QueryModel shared = model();
        parent.setNestedModel(branch);
        branch.setNestedModel(new QueryModelWrapper().of(shared, 1));
        branch.setUnionModel(new QueryModelWrapper().of(shared, 2));
        shared.setWhereClause(node("shared"));
        QueryModelGenerationState state = new QueryModelGenerationState();
        ObjectPool<ExpressionNode> pool = pool();
        state.begin(parent, pool);
        shared.setWhereClause(null);
        Assert.assertTrue(state.enterUnionBranch(branch, pool));
        Assert.assertEquals("shared", shared.getWhereClause().token);
        state.exitRegion(true);
        state.clear();
        Assert.assertEquals(0, state.getRetainedNodeCount());
    }

    @Test
    public void testWindowArgumentSubQueryRestoresPredicate() throws Exception {
        QueryModel root = model();
        QueryModel child = model();
        ExpressionNode predicate = node("predicate");
        child.setWhereClause(predicate);
        ExpressionNode query = node("query");
        query.queryModel = child;
        ExpressionNode args = node("case");
        args.args.add(node("1"));
        args.args.add(query);
        args.args.add(node("0"));
        args.paramCount = 3;
        ExpressionNode sum = node("sum");
        sum.rhs = args;
        sum.paramCount = 1;
        root.addBottomUpColumn(WindowExpression.FACTORY.newInstance().of("total", sum));
        QueryModelGenerationState state = new QueryModelGenerationState();
        ObjectPool<ExpressionNode> pool = pool();
        state.begin(root, pool);
        Assert.assertNotSame(predicate, child.getWhereClause());
        state.enterModel(root);
        for (int i = 0; i < 2; i++) {
            child.setWhereClause(null);
            Assert.assertTrue(state.enterRegion(child, pool));
            Assert.assertEquals("predicate", child.getWhereClause().token);
            state.exitRegion(true);
        }
        state.exitModel(root);
        state.clear();
        Assert.assertEquals(0, state.getRetainedNodeCount());
    }

    @Test
    public void testWindowClauseSubQueryRestoresPredicate() throws Exception {
        QueryModel root = model();
        QueryModel partitionChild = model();
        ExpressionNode partitionPredicate = node("partition_predicate");
        partitionChild.setWhereClause(partitionPredicate);
        ExpressionNode partitionQuery = node("partition_query");
        partitionQuery.queryModel = partitionChild;
        ExpressionNode partitionIn = node("in");
        partitionIn.lhs = node("k");
        partitionIn.rhs = partitionQuery;
        partitionIn.paramCount = 2;

        QueryModel orderChild = model();
        ExpressionNode orderPredicate = node("order_predicate");
        orderChild.setWhereClause(orderPredicate);
        ExpressionNode orderQuery = node("order_query");
        orderQuery.queryModel = orderChild;

        QueryModel frameChild = model();
        ExpressionNode framePredicate = node("frame_predicate");
        frameChild.setWhereClause(framePredicate);
        ExpressionNode frameQuery = node("frame_query");
        frameQuery.queryModel = frameChild;

        ExpressionNode sum = node("sum");
        sum.rhs = node("a");
        sum.paramCount = 1;
        WindowExpression window = WindowExpression.FACTORY.newInstance().of("total", sum);
        window.getPartitionBy().add(partitionIn);
        window.addOrderBy(orderQuery, 0);
        window.setRowsLoExpr(frameQuery, 0);
        sum.windowExpression = window;
        root.addBottomUpColumn(window);

        QueryModelGenerationState state = new QueryModelGenerationState();
        ObjectPool<ExpressionNode> pool = pool();
        state.begin(root, pool);
        Assert.assertTrue(state.isReady());
        Assert.assertNotSame(partitionPredicate, partitionChild.getWhereClause());
        Assert.assertNotSame(orderPredicate, orderChild.getWhereClause());
        Assert.assertNotSame(framePredicate, frameChild.getWhereClause());

        state.enterModel(root);
        for (int i = 0; i < 2; i++) {
            partitionChild.setWhereClause(null);
            orderChild.setWhereClause(null);
            frameChild.setWhereClause(null);

            Assert.assertTrue(state.enterRegion(partitionChild, pool));
            Assert.assertEquals("partition_predicate", partitionChild.getWhereClause().token);
            state.exitRegion(true);

            Assert.assertTrue(state.enterRegion(orderChild, pool));
            Assert.assertEquals("order_predicate", orderChild.getWhereClause().token);
            state.exitRegion(true);

            Assert.assertTrue(state.enterRegion(frameChild, pool));
            Assert.assertEquals("frame_predicate", frameChild.getWhereClause().token);
            state.exitRegion(true);
        }
        state.exitModel(root);
        state.clear();
        Assert.assertEquals(0, state.getRetainedNodeCount());
    }

    @Test
    public void testWindowWithoutSubQueryDoesNotSnapshotPredicates() throws Exception {
        QueryModel root = model();
        ExpressionNode predicate = node("predicate");
        root.setWhereClause(predicate);
        root.addBottomUpColumn(WindowExpression.FACTORY.newInstance().of("rn", node("row_number")));
        QueryModelGenerationState state = new QueryModelGenerationState();
        state.begin(root, pool());
        Assert.assertSame(predicate, root.getWhereClause());
        Assert.assertEquals(0, state.getWorkingCopyCount());
        Assert.assertEquals(0, state.getPreparationCount());
        Assert.assertEquals(0, state.getRetainedNodeCount());
    }

    private static QueryModel model() {
        return QueryModel.FACTORY.newInstance();
    }

    private static ExpressionNode node(String token) {
        return ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, token, 0, 0);
    }

    private static ObjectPool<ExpressionNode> pool() {
        return new ObjectPool<>(ExpressionNode.FACTORY, 32);
    }
}
