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
