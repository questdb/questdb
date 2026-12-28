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

package io.questdb.test.griffin.engine.functions.bool;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.QuaternaryFunction;
import io.questdb.griffin.engine.functions.RuntimeConstFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.bool.AndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.EagerAndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.OrFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Assert;
import org.junit.Test;

/**
 * Verifies O(1) constness, runtime-constness, and complexity on {@link OrFunctionFactory} and
 * {@link AndFunctionFactory} composite nodes and right-to-left short-circuiting on
 * {@link BinaryFunction}, {@link TernaryFunction}, and {@link QuaternaryFunction}.
 */
public class CompositeFunctionConstnessTest extends AbstractCairoTest {

    @Test
    public void testAndFunctionConstnessAllAritiesAndPositions() {
        final AndFunctionFactory factory = new AndFunctionFactory();
        final ObjList<Function> args = new ObjList<>(2);
        final IntList positions = new IntList(2);
        positions.add(0);
        positions.add(0);

        // Test 2-, 3-, 4-, and 5-term left-deep AND chains across every subset of
        // (runtimeConstant vs non-constant) operands and verify exact getBool() + flags.
        for (int arity = 2; arity <= 5; arity++) {
            final int masks = 1 << arity;
            for (int rcMask = 0; rcMask < masks; rcMask++) {
                Function acc = new StubBooleanFunction(false, (rcMask & 1) != 0, true);
                for (int i = 1; i < arity; i++) {
                    final boolean isRc = (rcMask & (1 << i)) != 0;
                    acc = invokeBinary(factory, args, positions, acc, new StubBooleanFunction(false, isRc, true));
                }
                final boolean expectedRc = rcMask == masks - 1;
                Assert.assertFalse("arity=" + arity + ", rcMask=" + rcMask, acc.isConstant());
                Assert.assertEquals("arity=" + arity + ", rcMask=" + rcMask, expectedRc, acc.isRuntimeConstant());
                Assert.assertEquals("arity=" + arity + ", rcMask=" + rcMask, arity * Function.COMPLEXITY_COLUMN, acc.getComplexity());
                Assert.assertTrue(acc.getBool(null));
                Misc.free(acc);
            }

            // Flip each operand to false in turn and confirm getBool() returns false.
            for (int falsePos = 0; falsePos < arity; falsePos++) {
                Function acc = new StubBooleanFunction(false, true, falsePos != 0);
                for (int i = 1; i < arity; i++) {
                    acc = invokeBinary(factory, args, positions, acc, new StubBooleanFunction(false, true, falsePos != i));
                }
                Assert.assertTrue(acc.isRuntimeConstant());
                Assert.assertFalse(acc.isConstant());
                Assert.assertFalse("arity=" + arity + ", falsePos=" + falsePos, acc.getBool(null));
                Misc.free(acc);
            }
        }

        // Constant folding on left/right still returns the non-constant operand or BooleanConstant.FALSE.
        final StubBooleanFunction rcLeaf = new StubBooleanFunction(false, true, true);
        Assert.assertSame(rcLeaf, invokeBinary(factory, args, positions, BooleanConstant.TRUE, rcLeaf));
        Assert.assertSame(rcLeaf, invokeBinary(factory, args, positions, rcLeaf, BooleanConstant.TRUE));
        Assert.assertSame(BooleanConstant.FALSE, invokeBinary(factory, args, positions, BooleanConstant.FALSE, new StubBooleanFunction(false, true, true)));
        Assert.assertSame(BooleanConstant.FALSE, invokeBinary(factory, args, positions, new StubBooleanFunction(false, true, true), BooleanConstant.FALSE));
    }

    @Test
    public void testAndOfManyConjuncts() {
        final AndFunctionFactory factory = new AndFunctionFactory();
        final String kinds = "FTftr";
        for (int arity = 3; arity <= 9; arity++) {
            // every shape of up to 6 conjuncts and as many of each longer list, with each kind at each position
            final int step = arity < 7 ? 1 : (int) Math.pow(kinds.length(), arity - 6) + 1;
            for (int code = 0, n = (int) Math.pow(kinds.length(), arity); code < n; code += step) {
                // F and T are constants, f and t values read from a row, and r a runtime constant that is true
                final StringBuilder sb = new StringBuilder();
                for (int i = 0, rest = code; i < arity; i++, rest /= kinds.length()) {
                    sb.append(kinds.charAt(rest % kinds.length()));
                }
                final String shape = sb.toString();
                final String variables = shape.replace("T", "");
                final IntList reads = new IntList();
                final int[] closeCounts = new int[arity];
                final Function and = factory.newInstance(0, recordingArgs(shape, reads, closeCounts), null, configuration, sqlExecutionContext);
                if (shape.indexOf('F') > -1) {
                    Assert.assertSame(shape, BooleanConstant.FALSE, and);
                } else if (variables.isEmpty()) {
                    Assert.assertSame(shape, BooleanConstant.TRUE, and);
                } else {
                    Assert.assertFalse(shape, and.isConstant());
                    Assert.assertEquals(shape, variables.replace("r", "").isEmpty(), and.isRuntimeConstant());
                    Assert.assertEquals(shape, variables.length() * Function.COMPLEXITY_COLUMN, and.getComplexity());
                    if (variables.length() > 1) {
                        Assert.assertEquals(shape, Function.COMPLEXITY_NONE, and.getOwnComplexity());
                    }
                    Assert.assertEquals(shape, variables.indexOf('f') < 0, and.getBool(null));
                    // reads the conjuncts in order up to the first that is false
                    final int firstFalse = shape.indexOf('f');
                    final String read = (firstFalse < 0 ? shape : shape.substring(0, firstFalse + 1)).replace("T", "");
                    Assert.assertEquals(shape, read.length(), reads.size());
                    for (int i = 0, position = -1; i < reads.size(); i++) {
                        do {
                            position++;
                        } while (shape.charAt(position) == 'T');
                        Assert.assertEquals(shape, position, reads.getQuick(i));
                    }
                    Misc.free(and);
                }
                for (int i = 0; i < arity; i++) {
                    Assert.assertEquals(shape + ", argument=" + i, 1, closeCounts[i]);
                }
            }
        }
    }

    @Test
    public void testAndOfNestedConjunctions() {
        final AndFunctionFactory factory = new AndFunctionFactory();
        // nested conjunctions of each size join the conjuncts around them
        for (int nestedSize : new int[]{2, 3, 4, 5, 6, 14, 15, 30}) {
            for (int falseAt = -1; falseAt < nestedSize + 2; falseAt++) {
                final StringBuilder shape = new StringBuilder("t".repeat(nestedSize + 2));
                if (falseAt > -1) {
                    shape.setCharAt(falseAt, 'f');
                }
                final IntList reads = new IntList();
                final int[] closeCounts = new int[shape.length()];
                final ObjList<Function> leaves = recordingArgs(shape.toString(), reads, closeCounts);
                final ObjList<Function> nested = new ObjList<>();
                nested.addAll(leaves, 1, nestedSize + 1);
                final ObjList<Function> args = new ObjList<>();
                args.add(leaves.getQuick(0));
                args.add(factory.newInstance(0, nested, null, configuration, sqlExecutionContext));
                args.add(leaves.getLast());
                final Function and = factory.newInstance(0, args, null, configuration, sqlExecutionContext);
                final ObjList<Function> conjuncts = new ObjList<>();
                AndFunctionFactory.collectConjuncts(and, conjuncts);
                Assert.assertEquals(leaves, conjuncts);
                Assert.assertEquals(falseAt < 0, and.getBool(null));
                Assert.assertEquals(falseAt < 0 ? shape.length() : falseAt + 1, reads.size());
                Misc.free(and);
                for (int closeCount : closeCounts) {
                    Assert.assertEquals(1, closeCount);
                }
            }
        }
    }

    @Test
    public void testAndLeftDeepChainScalesLinearly() {
        final int n = 200;
        final AndFunctionFactory factory = new AndFunctionFactory();
        final ObjList<Function> args = new ObjList<>(2);
        final IntList positions = new IntList(2);
        positions.add(0);
        positions.add(0);
        final long[] calls = new long[1];

        Function acc = new CountingBooleanFunction(false, false, true, calls);
        for (int i = 1; i < n; i++) {
            final Function rhs = new CountingBooleanFunction(false, false, true, calls);
            // Replay FunctionParser.visit(), SqlCodeGenerator.conjoin(), and per-node getComplexity() checks.
            Assert.assertFalse(acc.isConstant());
            Assert.assertFalse(rhs.isConstant());
            args.clear();
            args.add(acc);
            args.add(rhs);
            RuntimeConstFunction.foldBoundaryArgs(args, 2);
            acc = factory.newInstance(0, args, positions, configuration, sqlExecutionContext);
            Assert.assertEquals((i + 1) * Function.COMPLEXITY_COLUMN, acc.getComplexity());
        }
        Assert.assertFalse(acc.isConstant());
        Assert.assertFalse(acc.isRuntimeConstant());
        Assert.assertEquals(n * Function.COMPLEXITY_COLUMN, acc.getComplexity());
        Assert.assertTrue(acc.getBool(null));
        Misc.free(acc);

        // Strictly O(N): each leaf is inspected O(1) times, never O(N^2) / O(N^3).
        Assert.assertTrue("expected linear leaf checks, got " + calls[0], calls[0] <= n * 8L);
    }

    @Test
    public void testBinaryFunctionIsRuntimeConstantTruthTableAndShortCircuit() {
        // All 16 combinations of (lc, lrc, rc, rrc), including the edge case where a function
        // reports both isConstant() and isRuntimeConstant() as true.
        for (int mask = 0; mask < 16; mask++) {
            final boolean lc = (mask & 1) != 0;
            final boolean lrc = (mask & 2) != 0;
            final boolean rc = (mask & 4) != 0;
            final boolean rrc = (mask & 8) != 0;
            final boolean expected = (lc && rrc) || (rc && lrc) || (lrc && rrc);

            final long[] leftCalls = new long[1];
            final Function left = new CountingBooleanFunction(lc, lrc, true, leftCalls);
            final Function right = new StubBooleanFunction(rc, rrc, true);
            final BinaryFunction fn = new StubBinaryBooleanFunction(left, right);

            Assert.assertEquals("mask=" + mask, expected, fn.isRuntimeConstant());
            if (!rc && !rrc) {
                // Right operand alone rules out runtime-constness; left subtree must not be touched.
                Assert.assertEquals("mask=" + mask, 0, leftCalls[0]);
            }
        }

        // Left-deep generic BinaryFunction chain (e.g. arithmetic a.x + a.x + ...) of length 200:
        // checking isRuntimeConstant() at every step must stay O(N), never O(N^3).
        final int n = 200;
        final long[] leafCalls = new long[1];
        Function acc = new CountingBooleanFunction(false, false, true, leafCalls);
        for (int i = 1; i < n; i++) {
            final Function rhs = new CountingBooleanFunction(false, false, true, leafCalls);
            acc = new StubBinaryBooleanFunction(acc, rhs);
            Assert.assertFalse(acc.isRuntimeConstant());
        }
        Assert.assertTrue("expected linear leaf checks, got " + leafCalls[0], leafCalls[0] <= n * 3L);
    }

    @Test
    public void testMultiArgFunctionIsRuntimeConstantTruthTableShortCircuitAndRandomAccess() {
        // Empty MultiArgFunction is constant, never runtime-constant, and supports random access.
        final MultiArgFunction empty = new StubMultiArgBooleanFunctionA(new ObjList<>());
        Assert.assertTrue(empty.isConstant());
        Assert.assertFalse(empty.isRuntimeConstant());
        Assert.assertTrue(empty.supportsRandomAccess());

        // All 64 combinations of (c0, rc0, c1, rc1, c2, rc2) for 3 args:
        // must match (all (c || rc)) && (any rc), and short-circuit right-to-left.
        for (int mask = 0; mask < 64; mask++) {
            final boolean c0 = (mask & 1) != 0;
            final boolean rc0 = (mask & 2) != 0;
            final boolean c1 = (mask & 4) != 0;
            final boolean rc1 = (mask & 8) != 0;
            final boolean c2 = (mask & 16) != 0;
            final boolean rc2 = (mask & 32) != 0;

            final boolean expected = (c0 || rc0) && (c1 || rc1) && (c2 || rc2) && (rc0 || rc1 || rc2);
            final long[] leftCalls = new long[1];
            final ObjList<Function> fnArgs = new ObjList<>(3);
            fnArgs.add(new CountingBooleanFunction(c0, rc0, true, leftCalls));
            fnArgs.add(new StubBooleanFunction(c1, rc1, true));
            fnArgs.add(new StubBooleanFunction(c2, rc2, true));

            final MultiArgFunction fn = new StubMultiArgBooleanFunctionA(fnArgs);
            Assert.assertEquals("mask=" + mask, expected, fn.isRuntimeConstant());
            if ((!c2 && !rc2) || (!c1 && !rc1)) {
                Assert.assertEquals("mask=" + mask, 0, leftCalls[0]);
            }
            if (!(c0 && rc0) && !(c1 && rc1) && !(c2 && rc2)) {
                Assert.assertFalse("mask=" + mask, fn.isConstant() && fn.isRuntimeConstant());
            }
        }

        // supportsRandomAccess() must AND all children
        final Function raTrue = new StubBooleanFunction(false, false, true);
        final Function raFalse = new StubBooleanFunction(false, false, true) {
            @Override
            public boolean supportsRandomAccess() {
                return false;
            }
        };
        final ObjList<Function> allTrue = new ObjList<>(3);
        allTrue.add(raTrue);
        allTrue.add(raTrue);
        allTrue.add(raTrue);
        Assert.assertTrue(new StubMultiArgBooleanFunctionA(allTrue).supportsRandomAccess());

        for (int falsePos = 0; falsePos < 3; falsePos++) {
            final ObjList<Function> mixed = new ObjList<>(3);
            for (int i = 0; i < 3; i++) {
                mixed.add(i == falsePos ? raFalse : raTrue);
            }
            Assert.assertFalse("falsePos=" + falsePos, new StubMultiArgBooleanFunctionA(mixed).supportsRandomAccess());
        }
    }

    @Test
    public void testEagerAndReadsEveryConjunct() throws Exception {
        for (int arity = 2; arity <= 6; arity++) {
            for (int falseMask = 0; falseMask < 1 << arity; falseMask++) {
                final StringBuilder shape = new StringBuilder();
                for (int i = 0; i < arity; i++) {
                    shape.append((falseMask & 1 << i) != 0 ? 'f' : 't');
                }
                final IntList reads = new IntList();
                final int[] closeCounts = new int[arity];
                final Function and = EagerAndFunctionFactory.DESCRIPTOR.getFactory().newInstance(
                        0, recordingArgs(shape.toString(), reads, closeCounts), null, configuration, sqlExecutionContext);
                Assert.assertEquals(falseMask == 0, and.getBool(null));
                Assert.assertEquals(arity, reads.size());
                for (int i = 0; i < arity; i++) {
                    Assert.assertEquals(i, reads.getQuick(i));
                }
                Misc.free(and);
                for (int closeCount : closeCounts) {
                    Assert.assertEquals(1, closeCount);
                }
            }
        }
    }

    @Test
    public void testLongOrAndAndOnRightAndFullJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (2, null, '2024-01-01T00:01:00.000000Z'),
                    (4, 20, '2024-01-01T00:02:00.000000Z')
                    """);
            execute("""
                    INSERT INTO b VALUES
                    (1, 100, '2024-01-01T00:00:00.000000Z'),
                    (3, 300, '2024-01-01T00:01:00.000000Z')
                    """);

            final StringBuilder or300 = new StringBuilder();
            for (int i = 1; i <= 300; i++) {
                if (i > 1) {
                    or300.append(" OR ");
                }
                or300.append("a.x = ").append(i);
            }

            // 300-term OR on RIGHT JOIN: downgrades to Hash Join Light and drops unmatched right rows.
            final String rightOr = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE " + or300;
            assertQuery(rightOr)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "filter: a.x IN (1, 2,")
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            id\tk
                            1\t100
                            """);

            // 300-term OR on FULL JOIN: downgrades to Hash Left Outer Join Light, preserving unmatched left rows matching OR.
            final String fullOr = "SELECT a.id, b.k FROM a FULL JOIN b ON a.id = b.id WHERE " + or300 + " ORDER BY a.id";
            assertQuery(fullOr)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Left Join", "filter: a.x IN (1, 2,")
                    .withPlanContaining("Hash Left Outer Join Light")
                    .returns("""
                            id\tk
                            1\t100
                            4\tnull
                            """);

            // Non-null-rejecting 300-term OR keeps Hash Right Outer Join Light and unmatched right rows.
            final String nonRejOr = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x IS NULL OR " + or300 + " ORDER BY b.k";
            assertQuery(nonRejOr)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Right Join", "filter: a.x IN (null, 1, 2,")
                    .withPlanContaining("Hash Right Outer Join Light")
                    .returns("""
                            id\tk
                            1\t100
                            null\t300
                            """);

            // 300-term AND on RIGHT JOIN exercises SqlCodeGenerator.conjoin() over And/TernaryAnd/QuaternaryAnd.
            final StringBuilder and300 = new StringBuilder("a.x > 0");
            for (int i = 1001; i <= 1300; i++) {
                and300.append(" AND a.x != ").append(i);
            }
            final String rightAnd = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE " + and300;
            assertQuery(rightAnd)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "filter: a.x > 0 AND a.x NOT IN (1001, 1002,")
                    .withPlanContaining("Hash Join Light")
                    .returns("""
                            id\tk
                            1\t100
                            """);

            // Designated-timestamp OR list (>30 terms) still extracts timestamp intervals on RIGHT JOIN.
            final StringBuilder tsOr = new StringBuilder();
            for (int i = 0; i < 40; i++) {
                if (i > 0) {
                    tsOr.append(" OR ");
                }
                tsOr.append("a.ts = '2024-01-01T00:00:").append(i < 10 ? "0" : "").append(i).append(".000000Z'");
            }
            final String rightTsOr = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE " + tsOr;
            assertQuery(rightTsOr)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withBatchPlanContaining("Hash Join", "Interval Scan", "intervals: ts in 2024-01-01T00:00:00Z,")
                    .withPlanContaining("Interval forward scan on: a")
                    .returns("""
                            id\tk
                            1\t100
                            """);
        });
    }

    @Test
    public void testOrFunctionConstnessAndLinearScaling() {
        final OrFunctionFactory factory = new OrFunctionFactory();
        final ObjList<Function> args = new ObjList<>(2);
        final IntList positions = new IntList(2);
        positions.add(0);
        positions.add(0);

        // Constant folding and runtime-const propagation for 2-operand OR.
        for (int mask = 0; mask < 4; mask++) {
            final boolean lrc = (mask & 1) != 0;
            final boolean rrc = (mask & 2) != 0;
            final Function fn = invokeBinary(
                    factory,
                    args,
                    positions,
                    new StubBooleanFunction(false, lrc, false),
                    new StubBooleanFunction(false, rrc, true)
            );
            Assert.assertFalse(fn.isConstant());
            Assert.assertEquals("mask=" + mask, lrc && rrc, fn.isRuntimeConstant());
            Assert.assertTrue(fn.getBool(null));
            Misc.free(fn);
        }
        final StubBooleanFunction rcLeaf = new StubBooleanFunction(false, true, false);
        Assert.assertSame(rcLeaf, invokeBinary(factory, args, positions, BooleanConstant.FALSE, rcLeaf));
        Assert.assertSame(rcLeaf, invokeBinary(factory, args, positions, rcLeaf, BooleanConstant.FALSE));
        Assert.assertSame(BooleanConstant.TRUE, invokeBinary(factory, args, positions, BooleanConstant.TRUE, new StubBooleanFunction(false, true, false)));
        Assert.assertSame(BooleanConstant.TRUE, invokeBinary(factory, args, positions, new StubBooleanFunction(false, true, false), BooleanConstant.TRUE));

        // Left-deep 200-term OR chain: strictly O(N) leaf checks during bottom-up build and complexity walk.
        final int n = 200;
        final long[] leftDeepCalls = new long[1];
        Function leftAcc = new CountingBooleanFunction(false, false, false, leftDeepCalls);
        for (int i = 1; i < n; i++) {
            final Function rhs = new CountingBooleanFunction(false, false, i == n - 1, leftDeepCalls);
            Assert.assertFalse(leftAcc.isConstant());
            Assert.assertFalse(rhs.isConstant());
            args.clear();
            args.add(leftAcc);
            args.add(rhs);
            RuntimeConstFunction.foldBoundaryArgs(args, 2);
            leftAcc = factory.newInstance(0, args, positions, configuration, sqlExecutionContext);
            Assert.assertEquals((i + 1) * Function.COMPLEXITY_COLUMN, leftAcc.getComplexity());
        }
        Assert.assertFalse(leftAcc.isConstant());
        Assert.assertFalse(leftAcc.isRuntimeConstant());
        Assert.assertEquals(n * Function.COMPLEXITY_COLUMN, leftAcc.getComplexity());
        Assert.assertTrue(leftAcc.getBool(null));
        Misc.free(leftAcc);
        Assert.assertTrue("left-deep OR calls=" + leftDeepCalls[0], leftDeepCalls[0] <= n * 8L);

        // Right-deep 200-term OR chain: also strictly O(N).
        final long[] rightDeepCalls = new long[1];
        Function rightAcc = new CountingBooleanFunction(false, false, false, rightDeepCalls);
        for (int i = 1; i < n; i++) {
            final Function lhs = new CountingBooleanFunction(false, false, i == n - 1, rightDeepCalls);
            Assert.assertFalse(lhs.isConstant());
            Assert.assertFalse(rightAcc.isConstant());
            args.clear();
            args.add(lhs);
            args.add(rightAcc);
            RuntimeConstFunction.foldBoundaryArgs(args, 2);
            rightAcc = factory.newInstance(0, args, positions, configuration, sqlExecutionContext);
            Assert.assertEquals((i + 1) * Function.COMPLEXITY_COLUMN, rightAcc.getComplexity());
        }
        Assert.assertFalse(rightAcc.isConstant());
        Assert.assertFalse(rightAcc.isRuntimeConstant());
        Assert.assertEquals(n * Function.COMPLEXITY_COLUMN, rightAcc.getComplexity());
        Assert.assertTrue(rightAcc.getBool(null));
        Misc.free(rightAcc);
        Assert.assertTrue("right-deep OR calls=" + rightDeepCalls[0], rightDeepCalls[0] <= n * 8L);
    }

    @Test
    public void testQuaternaryFunctionIsRuntimeConstantTruthTableAndShortCircuit() {
        // All 256 combinations of (ac, arc, bc, brc, cc, crc, dc, drc).
        for (int mask = 0; mask < 256; mask++) {
            final boolean ac = (mask & 1) != 0;
            final boolean arc = (mask & 2) != 0;
            final boolean bc = (mask & 4) != 0;
            final boolean brc = (mask & 8) != 0;
            final boolean cc = (mask & 16) != 0;
            final boolean crc = (mask & 32) != 0;
            final boolean dc = (mask & 64) != 0;
            final boolean drc = (mask & 128) != 0;
            final boolean expected = (ac || arc) && (bc || brc) && (cc || crc) && (dc || drc) && (arc || brc || crc || drc);

            final long[] f0Calls = new long[1];
            final QuaternaryFunction fn = new StubQuaternaryBooleanFunction(
                    new CountingBooleanFunction(ac, arc, true, f0Calls),
                    new StubBooleanFunction(bc, brc, true),
                    new StubBooleanFunction(cc, crc, true),
                    new StubBooleanFunction(dc, drc, true)
            );
            Assert.assertEquals("mask=" + mask, expected, fn.isRuntimeConstant());
            if ((!dc && !drc) || (!cc && !crc) || (!bc && !brc)) {
                Assert.assertEquals("mask=" + mask, 0, f0Calls[0]);
            }
        }
    }

    @Test
    public void testRuntimeConstOrAndBoundaryFoldingReexecutesAcrossBinds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (2, 20, '2024-01-01T00:01:00.000000Z')
                    """);
            execute("""
                    INSERT INTO b VALUES
                    (1, 100, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, '2024-01-01T00:01:00.000000Z'),
                    (3, 300, '2024-01-01T00:02:00.000000Z')
                    """);

            // Runtime-constant 2/3/4/5-way AND and OR subtrees under a per-row OR/AND boundary
            // must fold properly and re-evaluate cleanly across bind variable flips on reopen.
            final String orWithAnd5 = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE a.x = 10 OR ($1 AND $2 AND $3 AND $4 AND $5) ORDER BY b.k";
            final ObjList<BindVarTuple> bindTuples = new ObjList<>(3);
            bindTuples.add(BindVarTuple.ok("all true", "id\tk\n1\t100\n2\t200\nnull\t300\n", s -> {
                for (int i = 0; i < 5; i++) {
                    s.setBoolean(i, true);
                }
            }));
            bindTuples.add(BindVarTuple.ok("last false", "id\tk\n1\t100\n", s -> {
                for (int i = 0; i < 4; i++) {
                    s.setBoolean(i, true);
                }
                s.setBoolean(4, false);
            }));
            bindTuples.add(BindVarTuple.ok("first false", "id\tk\n1\t100\n", s -> {
                s.setBoolean(0, false);
                for (int i = 1; i < 5; i++) {
                    s.setBoolean(i, true);
                }
            }));
            assertQuery(orWithAnd5)
                    .noLeakCheck()
                    .assertBinds(bindTuples);

            final String andWithOr2 = "SELECT a.id, b.k FROM a INNER JOIN b ON a.id = b.id"
                    + " WHERE a.x = 10 AND ($1 OR $2) ORDER BY b.k";
            bindVariableService.clear();
            bindVariableService.setBoolean(0, false);
            bindVariableService.setBoolean(1, true);
            try (RecordCursorFactory factory = select(andWithOr2)) {
                for (boolean[] pair : new boolean[][]{{false, true}, {false, false}, {true, false}, {true, true}}) {
                    bindVariableService.setBoolean(0, pair[0]);
                    bindVariableService.setBoolean(1, pair[1]);
                    sink.clear();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        println(factory, cursor);
                    }
                    final String expected = (pair[0] || pair[1]) ? "id\tk\n1\t100\n" : "id\tk\n";
                    Assert.assertEquals(pair[0] + "/" + pair[1], expected, sink.toString());
                }
            }
        });
    }

    @Test
    public void testTernaryFunctionIsRuntimeConstantTruthTableAndShortCircuit() {
        // All 64 combinations of (lc, lrc, cc, crc, rc, rrc).
        for (int mask = 0; mask < 64; mask++) {
            final boolean lc = (mask & 1) != 0;
            final boolean lrc = (mask & 2) != 0;
            final boolean cc = (mask & 4) != 0;
            final boolean crc = (mask & 8) != 0;
            final boolean rc = (mask & 16) != 0;
            final boolean rrc = (mask & 32) != 0;
            final boolean expected = (lc || lrc) && (cc || crc) && (rc || rrc) && (lrc || crc || rrc);

            final long[] leftCalls = new long[1];
            final TernaryFunction fn = new StubTernaryBooleanFunction(
                    new CountingBooleanFunction(lc, lrc, true, leftCalls),
                    new StubBooleanFunction(cc, crc, true),
                    new StubBooleanFunction(rc, rrc, true)
            );
            Assert.assertEquals("mask=" + mask, expected, fn.isRuntimeConstant());
            if ((!rc && !rrc) || (!cc && !crc)) {
                Assert.assertEquals("mask=" + mask, 0, leftCalls[0]);
            }
        }
    }

    /**
     * A function for each letter of the shape: F and T are constants, f and t are neither constant nor runtime constant,
     * and r is a runtime constant that is true. Each records its index in {@code reads} when read, and counts in
     * {@code closeCounts} how many times it was closed.
     */
    private static ObjList<Function> recordingArgs(String shape, IntList reads, int[] closeCounts) {
        final ObjList<Function> args = new ObjList<>();
        for (int i = 0, n = shape.length(); i < n; i++) {
            final int index = i;
            final char kind = shape.charAt(i);
            args.add(new StubBooleanFunction(Character.isUpperCase(kind), kind == 'r', kind != 'F' && kind != 'f') {
                @Override
                public void close() {
                    closeCounts[index]++;
                }

                @Override
                public boolean getBool(Record rec) {
                    if (!isConstant()) {
                        reads.add(index);
                    }
                    return super.getBool(rec);
                }
            });
        }
        return args;
    }

    private Function invokeBinary(
            FunctionFactory factory,
            ObjList<Function> args,
            IntList positions,
            Function lhs,
            Function rhs
    ) {
        args.clear();
        args.add(lhs);
        args.add(rhs);
        try {
            return factory.newInstance(0, args, positions, configuration, sqlExecutionContext);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static class CountingBooleanFunction extends StubBooleanFunction {
        private final long[] calls;

        CountingBooleanFunction(boolean isConstant, boolean isRuntimeConstant, boolean value, long[] calls) {
            super(isConstant, isRuntimeConstant, value);
            this.calls = calls;
        }

        @Override
        public int getComplexity() {
            calls[0]++;
            return super.getComplexity();
        }

        @Override
        public boolean isConstant() {
            calls[0]++;
            return super.isConstant();
        }

        @Override
        public boolean isRuntimeConstant() {
            calls[0]++;
            return super.isRuntimeConstant();
        }
    }

    private static class StubBinaryBooleanFunction extends BooleanFunction implements BinaryFunction {
        private final Function left;
        private final Function right;

        StubBinaryBooleanFunction(Function left, Function right) {
            this.left = left;
            this.right = right;
        }

        @Override
        public boolean getBool(Record rec) {
            return left.getBool(rec) || right.getBool(rec);
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public Function getRight() {
            return right;
        }
    }

    private static class StubBooleanFunction extends BooleanFunction {
        private final boolean isConstant;
        private final boolean isRuntimeConstant;
        private final boolean value;

        StubBooleanFunction(boolean isConstant, boolean isRuntimeConstant, boolean value) {
            this.isConstant = isConstant;
            this.isRuntimeConstant = isRuntimeConstant;
            this.value = value;
        }

        @Override
        public boolean getBool(Record rec) {
            return value;
        }

        @Override
        public boolean isConstant() {
            return isConstant;
        }

        @Override
        public boolean isRuntimeConstant() {
            return isRuntimeConstant;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("stub");
        }
    }

    private static class StubQuaternaryBooleanFunction extends BooleanFunction implements QuaternaryFunction {
        private final Function f0;
        private final Function f1;
        private final Function f2;
        private final Function f3;

        StubQuaternaryBooleanFunction(Function f0, Function f1, Function f2, Function f3) {
            this.f0 = f0;
            this.f1 = f1;
            this.f2 = f2;
            this.f3 = f3;
        }

        @Override
        public boolean getBool(Record rec) {
            return f0.getBool(rec) && f1.getBool(rec) && f2.getBool(rec) && f3.getBool(rec);
        }

        @Override
        public Function getFunc0() {
            return f0;
        }

        @Override
        public Function getFunc1() {
            return f1;
        }

        @Override
        public Function getFunc2() {
            return f2;
        }

        @Override
        public Function getFunc3() {
            return f3;
        }
    }

    private static class StubTernaryBooleanFunction extends BooleanFunction implements TernaryFunction {
        private final Function center;
        private final Function left;
        private final Function right;

        StubTernaryBooleanFunction(Function left, Function center, Function right) {
            this.left = left;
            this.center = center;
            this.right = right;
        }

        @Override
        public boolean getBool(Record rec) {
            return left.getBool(rec) && center.getBool(rec) && right.getBool(rec);
        }

        @Override
        public Function getCenter() {
            return center;
        }

        @Override
        public Function getLeft() {
            return left;
        }

        @Override
        public Function getRight() {
            return right;
        }
    }

    private static class StubMultiArgBooleanFunctionA extends BooleanFunction implements MultiArgFunction {
        private final ObjList<Function> args;

        StubMultiArgBooleanFunctionA(ObjList<Function> args) {
            this.args = args;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public boolean getBool(Record rec) {
            return true;
        }
    }

    private static class StubMultiArgBooleanFunctionB extends StubMultiArgBooleanFunctionA {
        StubMultiArgBooleanFunctionB(ObjList<Function> args) {
            super(args);
        }
    }

    private static class StubUnaryBooleanFunctionA extends BooleanFunction implements UnaryFunction {
        private final Function arg;

        StubUnaryBooleanFunctionA(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public boolean getBool(Record rec) {
            return arg.getBool(rec);
        }
    }
}
