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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
import io.questdb.griffin.model.TimestampMonotonicInverter;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.AsciiCharSequence;
import io.questdb.std.str.Utf8String;
import org.junit.Assert;
import org.junit.Test;

public class ExpressionNodeTest {

    @Test
    public void testClearResetsInheritedTimestampOrder() {
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 1);
        final ExpressionNode node = pool.next().of(ExpressionNode.LITERAL, "ts", 0, 0);
        Assert.assertFalse(node.isTimestampOrderInherited);

        node.isTimestampOrderInherited = true;
        node.clear();
        Assert.assertFalse(node.isTimestampOrderInherited);

        node.isTimestampOrderInherited = true;
        node.of(ExpressionNode.LITERAL, "other_ts", 0, 0);
        Assert.assertFalse(node.isTimestampOrderInherited);

        node.isTimestampOrderInherited = true;
        pool.clear();
        Assert.assertSame(node, pool.next());
        Assert.assertFalse(node.isTimestampOrderInherited);
    }

    @Test
    public void testClearResetsExpiryPolicy() {
        // SqlParser marks the nodes of an EXPIRE ROWS policy, whose TICK ranges evaluate without the
        // range order check. ExpressionNode instances are pooled, so a mark surviving clear() would
        // let the reader's own range land on a recycled node and stop failing.
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 1);
        final ExpressionNode node = pool.next().of(ExpressionNode.CONSTANT, "'$today..$now'", 0, 0);
        Assert.assertFalse(node.isExpiryPolicy);

        node.isExpiryPolicy = true;
        node.clear();
        Assert.assertFalse(node.isExpiryPolicy);

        node.isExpiryPolicy = true;
        node.of(ExpressionNode.CONSTANT, "'$today..$now'", 0, 0);
        Assert.assertFalse(node.isExpiryPolicy);

        node.isExpiryPolicy = true;
        pool.clear();
        Assert.assertSame(node, pool.next());
        Assert.assertFalse(node.isExpiryPolicy);
    }

    @Test
    public void testClearResetsJoinKeyEquality() {
        // FunctionParser dispatches mixed TIMESTAMP/TIMESTAMP_NS `=` nodes marked with
        // isJoinKeyEquality to EqTimestampKeyFunctionFactory. ExpressionNode instances are pooled,
        // so a mark surviving clear() would turn a later user-written `=` into key equality.
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 1);
        final ExpressionNode node = pool.next().of(ExpressionNode.OPERATION, "=", 0, 0);
        Assert.assertFalse(node.isJoinKeyEquality);

        node.isJoinKeyEquality = true;
        node.clear();
        Assert.assertFalse(node.isJoinKeyEquality);

        node.isJoinKeyEquality = true;
        node.of(ExpressionNode.OPERATION, "=", 0, 0);
        Assert.assertFalse(node.isJoinKeyEquality);

        node.isJoinKeyEquality = true;
        pool.clear();
        Assert.assertSame(node, pool.next());
        Assert.assertFalse(node.isJoinKeyEquality);
    }

    @Test
    public void testClearResetsOptimiserAndOffset() {
        // WhereClauseParser rebuilds an and_offset wrapper that SqlOptimiser marked over any column,
        // and rejects an unmarked one over a non-timestamp column as a hand-written call. ExpressionNode
        // instances are pooled, so a mark surviving clear() would let a later hand-written and_offset
        // that lands on a recycled node be rebuilt instead of rejected.
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 1);
        final ExpressionNode node = pool.next().of(ExpressionNode.FUNCTION, "and_offset", 0, 0);
        Assert.assertFalse(node.isOptimiserAndOffset);

        node.isOptimiserAndOffset = true;
        node.clear();
        Assert.assertFalse(node.isOptimiserAndOffset);

        node.isOptimiserAndOffset = true;
        node.of(ExpressionNode.FUNCTION, "and_offset", 0, 0);
        Assert.assertFalse(node.isOptimiserAndOffset);

        node.isOptimiserAndOffset = true;
        pool.clear();
        Assert.assertSame(node, pool.next());
        Assert.assertFalse(node.isOptimiserAndOffset);
    }

    @Test
    public void testClearResetsScanFilterCopy() {
        // SqlCodeGenerator drops the conjuncts that carry a non-zero scanFilterCopyKind from a scan.
        // ExpressionNode instances are pooled, so a kind surviving clear() would let a later conjunct
        // that the user wrote be dropped when it lands on a recycled node.
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 1);
        final ExpressionNode node = pool.next().of(ExpressionNode.OPERATION, "=", 0, 0);
        Assert.assertEquals(ExpressionNode.SCAN_FILTER_COPY_NONE, node.scanFilterCopyKind);

        for (byte kind : new byte[]{
                ExpressionNode.SCAN_FILTER_COPY_RESCANNED,
                ExpressionNode.SCAN_FILTER_COPY_DIRECT,
                ExpressionNode.SCAN_FILTER_COPY_AMPLIFIED
        }) {
            node.scanFilterCopyKind = kind;
            node.scanFilterCopyId = 7;
            node.scanFilterOriginId = 9;
            node.scanFilterOriginExecPos = 2;
            node.isNullExtensionFilter = true;
            node.clear();
            Assert.assertEquals(ExpressionNode.SCAN_FILTER_COPY_NONE, node.scanFilterCopyKind);
            Assert.assertEquals(0, node.scanFilterCopyId);
            Assert.assertEquals(0, node.scanFilterOriginId);
            Assert.assertEquals(-1, node.scanFilterOriginExecPos);
            Assert.assertFalse(node.isNullExtensionFilter);

            node.scanFilterCopyKind = kind;
            node.scanFilterCopyId = 7;
            node.scanFilterOriginId = 9;
            node.scanFilterOriginExecPos = 2;
            node.isNullExtensionFilter = true;
            node.of(ExpressionNode.OPERATION, "=", 0, 0);
            Assert.assertEquals(ExpressionNode.SCAN_FILTER_COPY_NONE, node.scanFilterCopyKind);
            Assert.assertEquals(0, node.scanFilterCopyId);
            Assert.assertEquals(0, node.scanFilterOriginId);
            Assert.assertEquals(-1, node.scanFilterOriginExecPos);
            Assert.assertFalse(node.isNullExtensionFilter);

            node.scanFilterCopyKind = kind;
            node.scanFilterCopyId = 7;
            node.scanFilterOriginId = 9;
            node.scanFilterOriginExecPos = 2;
            node.isNullExtensionFilter = true;
            pool.clear();
            Assert.assertSame(node, pool.next());
            Assert.assertEquals(ExpressionNode.SCAN_FILTER_COPY_NONE, node.scanFilterCopyKind);
            Assert.assertEquals(0, node.scanFilterCopyId);
            Assert.assertEquals(0, node.scanFilterOriginId);
            Assert.assertEquals(-1, node.scanFilterOriginExecPos);
            Assert.assertFalse(node.isNullExtensionFilter);
        }
    }

    @Test
    public void testDeepCloneAndCopyFromCarryExpiryPolicy() {
        // a copy of a node of an EXPIRE ROWS policy is still part of the policy
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 8);
        final ExpressionNode node = pool.next().of(ExpressionNode.FUNCTION, "in", 0, 0);
        node.paramCount = 2;
        node.lhs = pool.next().of(ExpressionNode.LITERAL, "ts", 0, 0);
        node.rhs = pool.next().of(ExpressionNode.CONSTANT, "'$today..$now'", 0, 6);
        node.isExpiryPolicy = true;
        node.rhs.isExpiryPolicy = true;

        final ExpressionNode clone = ExpressionNode.deepClone(pool, node);
        Assert.assertNotSame(node, clone);
        Assert.assertTrue(clone.isExpiryPolicy);
        Assert.assertTrue(clone.rhs.isExpiryPolicy);
        // the mark follows each node, not the tree
        Assert.assertFalse(clone.lhs.isExpiryPolicy);

        final ExpressionNode copy = pool.next().copyFrom(node);
        Assert.assertTrue(copy.isExpiryPolicy);

        node.isExpiryPolicy = false;
        Assert.assertTrue(clone.isExpiryPolicy);
        copy.copyFrom(node);
        Assert.assertFalse(copy.isExpiryPolicy);
        Assert.assertFalse(ExpressionNode.deepClone(pool, node).isExpiryPolicy);
    }

    @Test
    public void testDeepCloneAndCopyFromCarryInheritedTimestampOrder() {
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 4);
        final ExpressionNode node = pool.next().of(ExpressionNode.LITERAL, "ts", 0, 0);
        node.isTimestampOrderInherited = true;

        final ExpressionNode clone = ExpressionNode.deepClone(pool, node);
        Assert.assertNotSame(node, clone);
        Assert.assertTrue(clone.isTimestampOrderInherited);

        final ExpressionNode copy = pool.next().copyFrom(node);
        Assert.assertTrue(copy.isTimestampOrderInherited);

        node.isTimestampOrderInherited = false;
        Assert.assertTrue(clone.isTimestampOrderInherited);
        copy.copyFrom(node);
        Assert.assertFalse(copy.isTimestampOrderInherited);
        Assert.assertFalse(ExpressionNode.deepClone(pool, node).isTimestampOrderInherited);
    }

    @Test
    public void testDeepCloneAndCopyFromCarryJoinKeyEquality() {
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 8);
        final ExpressionNode node = pool.next().of(ExpressionNode.OPERATION, "=", 0, 0);
        node.lhs = pool.next().of(ExpressionNode.LITERAL, "a.ts", 0, 0);
        node.rhs = pool.next().of(ExpressionNode.LITERAL, "b.tsn", 0, 0);
        node.paramCount = 2;
        node.isJoinKeyEquality = true;

        final ExpressionNode clone = ExpressionNode.deepClone(pool, node);
        Assert.assertNotSame(node, clone);
        Assert.assertTrue(clone.isJoinKeyEquality);
        Assert.assertFalse(clone.lhs.isJoinKeyEquality);
        Assert.assertFalse(clone.rhs.isJoinKeyEquality);

        final ExpressionNode copy = pool.next().copyFrom(node);
        Assert.assertTrue(copy.isJoinKeyEquality);

        node.isJoinKeyEquality = false;
        Assert.assertTrue(clone.isJoinKeyEquality);
        copy.copyFrom(node);
        Assert.assertFalse(copy.isJoinKeyEquality);
        Assert.assertFalse(ExpressionNode.deepClone(pool, node).isJoinKeyEquality);
    }

    @Test
    public void testDeepCloneAndCopyFromCarryLateralDepth() {
        // LateralJoinRewriter pass 1 tags correlated refs with lateralDepth and later passes
        // branch on it (allLiteralsAreCorrelated, hasCorrelatedExprAtDepth, unqualified-ref
        // substitution). deepClone must carry the tag like copyFrom does, per the
        // "update deepClone method after adding a new field" invariant in ExpressionNode.
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 8);

        final ExpressionNode node = pool.next().of(ExpressionNode.LITERAL, "x", 0, 0);
        node.lateralDepth = 2;

        final ExpressionNode clone = ExpressionNode.deepClone(pool, node);
        Assert.assertEquals(2, clone.lateralDepth);

        final ExpressionNode copy = pool.next().copyFrom(node);
        Assert.assertEquals(2, copy.lateralDepth);
    }

    @Test
    public void testDeepCloneAndCopyFromCarryOptimiserAndOffset() {
        // A copy of an and_offset wrapper that SqlOptimiser marked is still the optimiser's wrapper, so
        // deepClone() and copyFrom() carry the mark; without it, WhereClauseParser would reject a copy
        // over a non-timestamp column as a hand-written call
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 4);
        final ExpressionNode node = pool.next().of(ExpressionNode.FUNCTION, "and_offset", 0, 0);
        node.isOptimiserAndOffset = true;

        final ExpressionNode clone = ExpressionNode.deepClone(pool, node);
        Assert.assertNotSame(node, clone);
        Assert.assertTrue(clone.isOptimiserAndOffset);

        final ExpressionNode copy = pool.next().copyFrom(node);
        Assert.assertTrue(copy.isOptimiserAndOffset);

        node.isOptimiserAndOffset = false;
        Assert.assertTrue(clone.isOptimiserAndOffset);
        copy.copyFrom(node);
        Assert.assertFalse(copy.isOptimiserAndOffset);
        Assert.assertFalse(ExpressionNode.deepClone(pool, node).isOptimiserAndOffset);
    }

    @Test
    public void testDeepCloneAndCopyFromCarryScanFilterCopy() {
        // SqlCodeGenerator snapshots a fused build's WHERE clause with deepClone() and finds the copies in
        // the snapshot, so the clone carries scanFilterCopyKind, as copyFrom() does; the conjunct's
        // children carry none of their own.
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 16);
        for (byte kind : new byte[]{
                ExpressionNode.SCAN_FILTER_COPY_RESCANNED,
                ExpressionNode.SCAN_FILTER_COPY_DIRECT,
                ExpressionNode.SCAN_FILTER_COPY_AMPLIFIED
        }) {
            final ExpressionNode node = pool.next().of(ExpressionNode.OPERATION, "=", 0, 0);
            node.lhs = pool.next().of(ExpressionNode.LITERAL, "sym", 0, 0);
            node.rhs = pool.next().of(ExpressionNode.CONSTANT, "'a'", 0, 0);
            node.paramCount = 2;
            node.scanFilterCopyKind = kind;
            node.scanFilterCopyId = 11;
            node.scanFilterOriginId = 13;
            node.scanFilterOriginExecPos = 3;
            node.isNullExtensionFilter = true;

            final ExpressionNode clone = ExpressionNode.deepClone(pool, node);
            Assert.assertNotSame(node, clone);
            Assert.assertEquals(kind, clone.scanFilterCopyKind);
            Assert.assertEquals(11, clone.scanFilterCopyId);
            Assert.assertEquals(13, clone.scanFilterOriginId);
            Assert.assertEquals(3, clone.scanFilterOriginExecPos);
            Assert.assertTrue(clone.isNullExtensionFilter);
            Assert.assertEquals(ExpressionNode.SCAN_FILTER_COPY_NONE, clone.lhs.scanFilterCopyKind);
            Assert.assertEquals(0, clone.lhs.scanFilterCopyId);
            Assert.assertEquals(-1, clone.lhs.scanFilterOriginExecPos);
            Assert.assertEquals(ExpressionNode.SCAN_FILTER_COPY_NONE, clone.rhs.scanFilterCopyKind);

            final ExpressionNode copy = pool.next().copyFrom(node);
            Assert.assertEquals(kind, copy.scanFilterCopyKind);
            Assert.assertEquals(11, copy.scanFilterCopyId);
            Assert.assertEquals(13, copy.scanFilterOriginId);
            Assert.assertEquals(3, copy.scanFilterOriginExecPos);
            Assert.assertTrue(copy.isNullExtensionFilter);

            node.scanFilterCopyKind = ExpressionNode.SCAN_FILTER_COPY_NONE;
            node.scanFilterCopyId = 0;
            node.scanFilterOriginId = 0;
            node.scanFilterOriginExecPos = -1;
            node.isNullExtensionFilter = false;
            Assert.assertEquals(kind, clone.scanFilterCopyKind);
            Assert.assertEquals(11, clone.scanFilterCopyId);
            copy.copyFrom(node);
            Assert.assertEquals(ExpressionNode.SCAN_FILTER_COPY_NONE, copy.scanFilterCopyKind);
            Assert.assertEquals(0, copy.scanFilterCopyId);
            Assert.assertEquals(0, copy.scanFilterOriginId);
            Assert.assertEquals(-1, copy.scanFilterOriginExecPos);
            Assert.assertFalse(copy.isNullExtensionFilter);
            Assert.assertEquals(ExpressionNode.SCAN_FILTER_COPY_NONE, ExpressionNode.deepClone(pool, node).scanFilterCopyKind);
        }
    }

    @Test
    public void testDeepCloneAndCopyFromCarryScalarBoundHolder() {
        // The holder is a compile-time link shared by reference (like queryModel): the pruning
        // bound publishes a single frozen value into it and every residual re-compile - including
        // ones fed a cloned filter expression on the filter-stealing path - must read that same
        // holder. Dropping it on clone makes FunctionParser re-open the sub-query per worker.
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 8);
        final ScalarTimestampBoundHolder holder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);

        final ExpressionNode node = pool.next().of(ExpressionNode.QUERY, "query", 0, 0);
        node.scalarBoundHolder = holder;

        final ExpressionNode clone = ExpressionNode.deepClone(pool, node);
        Assert.assertSame(holder, clone.scalarBoundHolder);

        final ExpressionNode copy = pool.next().copyFrom(node);
        Assert.assertSame(holder, copy.scalarBoundHolder);
    }

    @Test
    public void testClearResetsScalarBoundHolder() {
        // ExpressionNode instances are pooled and recycled across compiles. A holder surviving
        // clear() would let a later, unrelated query resolve its sub-query node to a stale
        // ScalarSubQueryBoundRefFunction and read a bound frozen by a previous execution.
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 8);
        final ExpressionNode node = pool.next().of(ExpressionNode.QUERY, "query", 0, 0);
        node.scalarBoundHolder = new ScalarTimestampBoundHolder(ColumnType.TIMESTAMP);

        node.clear();
        Assert.assertNull(node.scalarBoundHolder);
    }

    @Test
    public void testDeepCloneAndCopyFromCarrySharedTickInverter() {
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 8);
        try (TimestampMonotonicInverter inverter = new TimestampMonotonicInverter(
                null, null, (short) 0, Long.MIN_VALUE, null, (short) 0, Long.MAX_VALUE, false, MicrosTimestampDriver.INSTANCE
        )) {
            final ExpressionNode node = pool.next().of(ExpressionNode.FUNCTION, "in", 0, 0);
            node.sharedTickInverter = inverter;

            final ExpressionNode clone = ExpressionNode.deepClone(pool, node);
            Assert.assertSame(inverter, clone.sharedTickInverter);

            final ExpressionNode copy = pool.next().copyFrom(node);
            Assert.assertSame(inverter, copy.sharedTickInverter);

            node.clear();
            Assert.assertNull(node.sharedTickInverter);
        }
    }

    @Test
    public void testDeepCloneHandlesVeryDeepTreesWithoutStackOverflow() {
        final int depth = 20_000;
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 1024);
        final ObjectPool<WindowExpression> windowPool = new ObjectPool<>(WindowExpression.FACTORY, 16);

        // 1. Right-skewed rhs chain of depth 20,000 (well past DEEP_CLONE_ITERATIVE_DEPTH and -Xss1m):
        //    both deepClone() and deepCloneSharingQueries() must succeed iteratively and preserve fields.
        final ExpressionNode queryLeaf = pool.next().of(ExpressionNode.QUERY, "subq", 0, depth);
        ExpressionNode rhsChain = queryLeaf;
        for (int i = depth - 1; i >= 0; i--) {
            final ExpressionNode node = pool.next().of(ExpressionNode.FUNCTION, "coalesce", 0, i);
            node.paramCount = 2;
            node.lhs = pool.next().of(ExpressionNode.LITERAL, "a.id", 0, i);
            node.rhs = rhsChain;
            if (i == 100) {
                node.scanFilterCopyKind = ExpressionNode.SCAN_FILTER_COPY_DIRECT;
                node.scanFilterCopyId = 42;
                node.lateralDepth = 3;
                node.isJoinKeyEquality = true;
                node.isOptimiserAndOffset = true;
                final WindowExpression win = windowPool.next().of("w", node);
                win.getPartitionBy().add(pool.next().of(ExpressionNode.LITERAL, "p", 0, i));
                node.windowExpression = win;
            }
            rhsChain = node;
        }

        final ExpressionNode plainClone = ExpressionNode.deepClone(pool, rhsChain);
        ExpressionNode origCur = rhsChain;
        ExpressionNode cloneCur = plainClone;
        for (int i = 0; i < depth; i++) {
            Assert.assertNotSame(origCur, cloneCur);
            Assert.assertEquals(origCur.position, cloneCur.position);
            Assert.assertEquals(origCur.token, cloneCur.token);
            Assert.assertNotSame(origCur.lhs, cloneCur.lhs);
            Assert.assertEquals("a.id", cloneCur.lhs.token);
            if (i == 100) {
                Assert.assertEquals(ExpressionNode.SCAN_FILTER_COPY_DIRECT, cloneCur.scanFilterCopyKind);
                Assert.assertEquals(42, cloneCur.scanFilterCopyId);
                Assert.assertEquals(3, cloneCur.lateralDepth);
                Assert.assertTrue(cloneCur.isJoinKeyEquality);
                Assert.assertTrue(cloneCur.isOptimiserAndOffset);
                Assert.assertSame(origCur.windowExpression, cloneCur.windowExpression);
            }
            origCur = origCur.rhs;
            cloneCur = cloneCur.rhs;
        }
        Assert.assertNotSame(queryLeaf, cloneCur);
        Assert.assertEquals(ExpressionNode.QUERY, cloneCur.type);

        final ExpressionNode sharedClone = ExpressionNode.deepCloneSharingQueries(pool, windowPool, rhsChain);
        origCur = rhsChain;
        cloneCur = sharedClone;
        for (int i = 0; i < depth; i++) {
            Assert.assertNotSame(origCur, cloneCur);
            if (i == 100) {
                Assert.assertNotNull(cloneCur.windowExpression);
                Assert.assertNotSame(origCur.windowExpression, cloneCur.windowExpression);
                Assert.assertSame(cloneCur, cloneCur.windowExpression.getAst());
                Assert.assertEquals(1, cloneCur.windowExpression.getPartitionBy().size());
                Assert.assertNotSame(
                        origCur.windowExpression.getPartitionBy().getQuick(0),
                        cloneCur.windowExpression.getPartitionBy().getQuick(0)
                );
            }
            origCur = origCur.rhs;
            cloneCur = cloneCur.rhs;
        }
        Assert.assertSame(queryLeaf, cloneCur);

        // 2. Left-skewed lhs chain and multi-arg args chain (with null entry) of depth 20,000.
        ExpressionNode lhsChain = pool.next().of(ExpressionNode.LITERAL, "x", 0, depth);
        for (int i = depth - 1; i >= 0; i--) {
            final ExpressionNode node = pool.next().of(ExpressionNode.OPERATION, "+", 0, i);
            node.paramCount = 2;
            node.lhs = lhsChain;
            node.rhs = pool.next().of(ExpressionNode.CONSTANT, "1", 0, i);
            lhsChain = node;
        }
        final ExpressionNode lhsClone = ExpressionNode.deepClone(pool, lhsChain);
        origCur = lhsChain;
        cloneCur = lhsClone;
        for (int i = 0; i < depth; i++) {
            Assert.assertNotSame(origCur, cloneCur);
            Assert.assertEquals(i, cloneCur.position);
            Assert.assertNotSame(origCur.rhs, cloneCur.rhs);
            origCur = origCur.lhs;
            cloneCur = cloneCur.lhs;
        }
        Assert.assertNotSame(origCur, cloneCur);
        Assert.assertEquals("x", cloneCur.token);

        ExpressionNode argsChain = pool.next().of(ExpressionNode.LITERAL, "leaf", 0, depth);
        for (int i = depth - 1; i >= 0; i--) {
            final ExpressionNode node = pool.next().of(ExpressionNode.FUNCTION, "f", 0, i);
            node.paramCount = 3;
            node.args.add(pool.next().of(ExpressionNode.CONSTANT, "0", 0, i));
            node.args.add(null);
            node.args.add(argsChain);
            argsChain = node;
        }
        final ExpressionNode argsClone = ExpressionNode.deepClone(pool, argsChain);
        origCur = argsChain;
        cloneCur = argsClone;
        for (int i = 0; i < depth; i++) {
            Assert.assertNotSame(origCur, cloneCur);
            Assert.assertEquals(3, cloneCur.args.size());
            Assert.assertNotSame(origCur.args.getQuick(0), cloneCur.args.getQuick(0));
            Assert.assertNull(cloneCur.args.getQuick(1));
            origCur = origCur.args.getQuick(2);
            cloneCur = cloneCur.args.getQuick(2);
        }
        Assert.assertNotSame(origCur, cloneCur);
        Assert.assertEquals("leaf", cloneCur.token);
    }

    @Test
    public void testReassociateConstantsHandlesVeryDeepTreesWithoutStackOverflow() {
        final ObjectPool<ExpressionNode> pool = new ObjectPool<>(ExpressionNode.FACTORY, 64);
        final int depth = 20_000;

        // 1. Right-skewed 20,000-deep function chain with constant tail.
        ExpressionNode funcChain = pool.next().of(ExpressionNode.CONSTANT, "1", 0, depth);
        for (int i = depth - 1; i >= 0; i--) {
            final ExpressionNode node = pool.next().of(ExpressionNode.FUNCTION, "coalesce", 0, i);
            node.paramCount = 2;
            node.lhs = pool.next().of(ExpressionNode.LITERAL, "x", 0, i);
            node.rhs = funcChain;
            funcChain = node;
        }
        Assert.assertFalse(funcChain.reassociateConstants(false));

        // 2. Left-skewed 20,000-deep associative `and` chain: (((x and true) and true) ... and true)
        //    must regroup into x and (const tree) without overflowing the stack.
        final ExpressionNode colLeaf = pool.next().of(ExpressionNode.LITERAL, "x", 0, 0);
        ExpressionNode andChain = colLeaf;
        for (int i = 0; i < depth; i++) {
            final ExpressionNode node = pool.next().of(ExpressionNode.OPERATION, "and", 0, i + 1);
            node.paramCount = 2;
            node.lhs = andChain;
            node.rhs = pool.next().of(ExpressionNode.CONSTANT, "true", 0, i + 1);
            andChain = node;
        }
        Assert.assertFalse(andChain.reassociateConstants(false));
        Assert.assertSame(colLeaf, andChain.lhs);
        Assert.assertTrue(andChain.rhs.isConstantExpression);

        // 3. All-constant 20,000-deep `+` chain returns true and marks root constant.
        ExpressionNode constChain = pool.next().of(ExpressionNode.CONSTANT, "1", 0, 0);
        for (int i = 0; i < depth; i++) {
            final ExpressionNode node = pool.next().of(ExpressionNode.OPERATION, "+", 0, i + 1);
            node.paramCount = 2;
            node.lhs = constChain;
            node.rhs = pool.next().of(ExpressionNode.CONSTANT, "1", 0, i + 1);
            constChain = node;
        }
        Assert.assertTrue(constChain.reassociateConstants(false));
        Assert.assertTrue(constChain.isConstantExpression);
    }

    @Test
    public void testDeepHashCodeConsistentWithCompareNodesExact() {
        // AsciiCharSequence does not override hashCode(), so it uses identity-based Object.hashCode().
        // This test verifies that deepHashCode uses content-based hashing for tokens,
        // consistent with compareNodesExact which uses Chars.equals for comparison.
        AsciiCharSequence token1 = new AsciiCharSequence().of(new Utf8String("test"));
        AsciiCharSequence token2 = new AsciiCharSequence().of(new Utf8String("test"));

        // Sanity check: tokens are different instances with same content
        Assert.assertNotSame(token1, token2);

        ExpressionNode node1 = ExpressionNode.FACTORY.newInstance();
        ExpressionNode node2 = ExpressionNode.FACTORY.newInstance();

        // Use CONSTANT type which uses case-sensitive Chars.equals in compareNodesExact
        node1.of(ExpressionNode.CONSTANT, token1, 0, 0);
        node2.of(ExpressionNode.CONSTANT, token2, 0, 0);

        // Nodes should be equal by content
        Assert.assertTrue(ExpressionNode.compareNodesExact(node1, node2));

        // Hash codes must be equal for equal nodes (hash/equality contract)
        Assert.assertEquals(ExpressionNode.deepHashCode(node1), ExpressionNode.deepHashCode(node2));
    }

    @Test
    public void testEmptyLiteral() {
        ExpressionNode node = ExpressionNode.FACTORY.newInstance();
        node.of(ExpressionNode.LITERAL, "", 0, 0);
        Assert.assertEquals(ExpressionNode.LITERAL, node.type);
    }

}
