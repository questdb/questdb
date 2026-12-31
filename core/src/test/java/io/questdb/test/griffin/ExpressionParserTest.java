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

package io.questdb.test.griffin;

import io.questdb.griffin.ExpressionParser;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;

public class ExpressionParserTest extends AbstractCairoTest {
    private final static RpnBuilder rpnBuilder = new RpnBuilder();

    @Test
    public void testAllInvalidOperator() {
        assertFail(
                "a || all(b)",
                2,
                "unexpected operator"
        );
    }

    @Test
    public void testAllNoOperator() {
        assertFail(
                "a all(b)",
                2,
                "missing operator"
        );
    }

    @Test
    public void testAllNotEqual() throws SqlException {
        x("a b <>all", "a <> all(b)");
        x("a b <>all", "a != all(b)");
    }

    @Test
    public void testArrayCast() throws SqlException {
        x("'{1, 2, 3, 4}' double[] cast", "cast('{1, 2, 3, 4}' as double[])");
    }

    @Test
    public void testArrayConstruct() throws SqlException {
        x("1 2 3 ARRAY", "ARRAY[1, 2, 3]");
        x("1 2 ARRAY 3 ARRAY", "ARRAY[1, [2], 3]");
        x("1 2 3 4 ARRAY ARRAY 5 ARRAY", "ARRAY[1, [2, [3, 4]], 5]");
        x("x 1 []", "x[1]");
        x("x 1 2 []", "x[1, 2]");
        x("x.y 1 2 []", "x.y[1, 2]");
        x("b i [] c i [] func", "func(b[i], c[i])");
        x("1 2 func 3 ARRAY", "ARRAY[1, func(2), 3]");
        x("1 func 2 []", "func(1)[2]");
        x("1 2 func 3 [] 4 ARRAY", "ARRAY[1, func(2)[3], 4]");
        x("1 2 func ARRAY 3 ARRAY", "ARRAY[1, [func(2)], 3]");
        x("1 2 ARRAY 3 ARRAY", "ARRAY[1, ARRAY[2], 3]");
        x("1 ARRAY 2 []", "ARRAY[1][2]");
        x("1 2 ARRAY 3 [] 4 ARRAY", "ARRAY[1, ARRAY[2][3], 4]");
    }

    @Test
    public void testArrayConstructInvalid() {
        assertFail("ARRAY[1", 5, "unbalanced [");
        assertFail("ARRAY[1, [1]", 5, "unbalanced [");
        assertFail("ARRAY[1 2]", 8, "dangling expression");
    }

    @Test
    public void testArrayDereferenceExpr() throws SqlException {
        x("a i 10 + []", "a[i+10]");
    }

    @Test
    public void testArrayDereferenceMissingIndex() {
        assertFail(
                "a[]",
                2,
                "empty brackets"
        );
    }

    @Test
    public void testArrayDereferenceNotClosedEndOfExpression() {
        assertFail(
                "a[",
                1,
                "unbalanced ["
        );
    }

    @Test
    public void testArrayDereferenceNotClosedEndOfFunctionCall() {
        assertFail(
                "f(a[)",
                3,
                "unbalanced ["
        );
    }

    @Test
    public void testArrayDereferenceNotClosedFunctionArg() {
        assertFail(
                "f(b,a[,c)",
                6,
                "missing arguments"
        );
    }

    @Test
    public void testArrayDereferencePriority() throws SqlException {
        x(
                "nspname 'pg_toast' <> nspname '^pg_temp_' !~ nspname true pg_catalog.current_schemas 1 [] = or and",
                "nspname <> 'pg_toast' AND (nspname !~ '^pg_temp_'  OR nspname = (pg_catalog.current_schemas(true))[1])"
        );
    }

    @Test
    public void testArrayTypeErrorRecovery() throws Exception {
        // Test that parser can handle multiple errors in sequence
        assertQuery("select null::double [], null::int []")
                .fails(20, "array type requires no whitespace");

        // Test error recovery with different constructs
        assertQuery("select x, null::double [], y from table")
                .fails(23, "array type requires no whitespace");

        // Test complex expressions with array errors
        assertQuery("select (select null::double [] from dual)")
                .fails(28, "array type requires no whitespace");
    }

    @Test
    public void testBetweenConstantAndSelect() {
        assertFail(
                "x between select and 10",
                10,
                "constant expected"
        );
    }

    @Test
    public void testBetweenFollowedBySubquery() throws Exception {
        final String where = "SELECT x FROM long_sequence(5) WHERE ";
        final String one = "(SELECT count() FROM long_sequence(1))";
        final String[][] cases = {
                {"(x BETWEEN 1 AND 3 OR x < 0) AND x > " + one, "x\n2\n3\n"},
                {"x > " + one + " AND (x BETWEEN 1 AND 3 OR x < 0)", "x\n2\n3\n"},
                {"((x BETWEEN 1 AND 4) OR x < 0) AND (x > " + one + ")", "x\n2\n3\n4\n"},
                {"length(concat(x BETWEEN 2 AND 4)) = 4 AND x > " + one, "x\n2\n3\n4\n"},
                {"CAST(x BETWEEN 2 AND 4 AS INT) = 1 AND x > " + one, "x\n2\n3\n4\n"},
                {"CASE WHEN x BETWEEN 2 AND 4 THEN 1 ELSE 0 END = 1 AND x > " + one, "x\n2\n3\n4\n"},
                {"x BETWEEN 1 AND 4 AND (x BETWEEN 2 AND 5 OR x < 0) AND x > " + one, "x\n2\n3\n4\n"},
                {"(x BETWEEN 1 AND 4) AND (x BETWEEN 2 AND 5) AND x < (SELECT count() + 3 FROM long_sequence(1))", "x\n2\n3\n"},
                {"x::TIMESTAMP BETWEEN (SELECT 1::TIMESTAMP) AND (SELECT 3::TIMESTAMP)", "x\n1\n2\n3\n"},
                {"(x BETWEEN 1 AND 3 OR x < 0) AND x > (DECLARE @a := 1 SELECT @a)", "x\n2\n3\n"},
                {"x > (DECLARE @a := 1 SELECT @a) AND x BETWEEN 1 AND 4", "x\n2\n3\n4\n"},
        };
        for (String[] c : cases) {
            assertQuery(where + c[0]).returns(c[1]);
        }
    }

    @Test
    public void testBetweenOperandSelectOrDeclare() {
        assertFail("x between 1 and select 10", 16, "constant expected");
        assertFail("x between declare @a := 1 and 10", 10, "constant expected");
        assertFail("x between 1 and 3 and y between select and 10", 32, "constant expected");
        assertFail("(x between 1 and 3) and y between 1 and select 10", 40, "constant expected");
        assertFail("x between (y between 1 and 2) and select 10", 13, "between statements cannot be nested");
    }

    @Test
    public void testBetweenInArrayIndexFollowedBySubquery() throws SqlException {
        // the BETWEEN ends with the brackets of the index, so the subquery after them is no operand of it
        x("a b 1 2 between []  (select-choose c from (t)) =", "a[b between 1 and 2] = (select c from t)");
        x("b 1 2 between ARRAY  (select-choose c from (t)) =", "ARRAY[b between 1 and 2] = (select c from t)");
        assertFail("a[b between 1 and select c from t]", 18, "constant expected");
    }

    @Test
    public void testBinaryMinus() throws Exception {
        x("4 c -", "4-c");
    }

    @Test
    public void testBooleanLogicPrecedence() throws Exception {
        x("x y not =", "x = NOT y");
    }

    @Test
    public void testBrutalArraySyntaxErrors() throws Exception {
        // Multiple consecutive brackets
        assertQuery("select null::[][][]")
                .fails(13, "type definition is expected");
        assertQuery("select null::][")
                .fails(13, "syntax error");

        // Brackets with numbers (common user mistake)
        assertQuery("select null::double[1]")
                .fails(20, "']' expected");
        assertQuery("select null::int[0]")
                .fails(17, "']' expected");
        assertQuery("select null::varchar[255]")
                .fails(21, "']' expected");

        // Brackets with expressions
        assertQuery("select null::double[x+1]")
                .fails(20, "']' expected");
        assertQuery("select null::int[null]")
                .fails(17, "']' expected");

        // Weird spacing patterns in brackets
        assertQuery("select null::double[ ]")
                .fails(21, "expected 'double[]' but found 'double[ ]'");
        assertQuery("select null::int[\t]")
                .fails(18, "expected 'int[]' but found 'int[\t]'");
        assertQuery("select null::varchar[\n]")
                .fails(22, "expected 'varchar[]' but found 'varchar[\n]'");

        // Mixed bracket types
        assertQuery("select null::double(]")
                .fails(20, "syntax error");
        assertQuery("select null::int[)")
                .fails(17, "']' expected");

        // Unicode brackets (if parser somehow accepts them)
        assertQuery("select null::double【】")
                .fails(13, "unsupported cast");
        assertQuery("select null::int〔〕")
                .fails(13, "unsupported cast");

        // Extreme whitespace variations
        assertQuery("select null::double\t\t\t[]")
                .fails(22, "array type requires no whitespace: expected 'double[]' but found 'double\t\t\t []'");

        // NBSP is NOT picked up by Character.isWhitespace()
        assertQuery("select null::int\u00A0[]")
                .fails(13, "unsupported cast"); // Non-breaking space
        assertQuery("select null::varchar\u2003[]")
                .fails(21, "array type requires no whitespace: expected 'varchar[]' but found 'varchar  []'"); // Em space

        // Extremely long type names with spaces
        assertQuery("select null::doubleprecision []")
                .fails(29, "array type requires no whitespace: expected 'doubleprecision[]' but found 'doubleprecision  []'");

        // Case sensitivity issues
        assertQuery("select null::DOUBLE []")
                .fails(20, "array type requires no whitespace");
        assertQuery("select null::Double []")
                .fails(20, "array type requires no whitespace");
        assertQuery("select null::dOuBlE []")
                .fails(20, "array type requires no whitespace");

        // Multiple spaces of different types
        assertQuery("select null::double \t []")
                .fails(22, "array type requires no whitespace");
        assertQuery("select null::int  \t  []")
                .fails(21, "array type requires no whitespace");

        // Nested cast errors
        assertQuery("select cast(cast(null as double []) as int)")
                .fails(32, "array type requires no whitespace");

        // Array in function parameters
        assertQuery("select abs(null::double [])")
                .fails(24, "array type requires no whitespace");

        // Array in complex expressions
        assertQuery("select (1 + null::int []) * 2")
                .fails(22, "array type requires no whitespace");
        assertQuery("select case when true then null::double [] else null end")
                .fails(40, "array type requires no whitespace");
    }

    @Test
    public void testBug1() throws SqlException {
        x("2022.yyyy", "'2022'.'yyyy'");
    }

    @Test
    public void testCannotConsumeArgumentOutsideOfBrace() {
        assertFail("a+(*b)", 3, "too few arguments for '*' [found=1,expected=2]");
    }

    @Test
    public void testCaseAsArrayIndex() throws SqlException {
        x(
                "a b 1 3 4 case []",
                "a[case b when 1 then 3 else 4 end]"
        );
    }

    @Test
    public void testCaseAsArrayIndexAnotherArray() throws SqlException {
        x(
                "a b 1 b 3 [] 4 case []",
                "a[case b when 1 then b[3] else 4 end]"
        );
    }

    @Test
    public void testCaseDanglingBrace() {
        assertFail(
                "1 + (case x when 1 then 'a') when 2 then 'b' end",
                5,
                "unbalanced 'case'"
        );
    }

    @Test
    public void testCaseDanglingBraceAroundWhen() {
        // the inner 'when' flushes the brace, and the ')' after it used to flush the 'case'
        assertFail(
                "1 + case when (v when 1) then (1) else (2) end",
                4,
                "unbalanced 'case'"
        );
    }

    @Test
    public void testCaseDanglingBraceBeforeWhen() {
        assertFail(
                "case (when v > 1 then 1 else 2 end)",
                0,
                "unbalanced 'case'"
        );
        assertFail(
                "1 + case (when v > 1 then 1 else 2 end)",
                4,
                "unbalanced 'case'"
        );
    }

    @Test
    public void testCaseDanglingBraceInNestedCase() {
        // the error points at the innermost 'case', the one the brace is written in
        assertFail(
                "1 + case when x then (case (when a then b end)) end",
                22,
                "unbalanced 'case'"
        );
    }

    @Test
    public void testCaseDanglingBracketAroundKeyword() {
        assertFail("1 + case when a[when 1] then 1 else 2 end", 4, "unbalanced 'case'");
        assertFail("1 + case when x then a[1, 2, 3, end]", 4, "unbalanced 'case'");
        assertFail("1 + case when x then ARRAY[1, when 2] else 2 end", 4, "unbalanced 'case'");
        assertFail("1 + case when x then ARRAY[1, 2, 3, end]", 4, "unbalanced 'case'");
    }

    @Test
    public void testCaseDanglingCastAroundKeyword() {
        assertFail("1 + case cast(when v > 1 then 1 else 2 end as int)", 4, "unbalanced 'case'");
        assertFail("1 + case when cast(v when 1 as int) then 1 end", 4, "unbalanced 'case'");
    }

    @Test
    public void testCaseDanglingDotAfterEnd() {
        assertFail(
                "case x when 1 then 'a' when 2 then 'b' end.foo",
                42,
                "'.' is unexpected here"
        );
    }

    @Test
    public void testCaseDanglingDotAfterEndInExpression() {
        assertFail(
                "1 + case x when 1 then 'a' when 2 then 'b' end.foo",
                46,
                "'.' is unexpected here"
        );
    }

    @Test
    public void testCaseDanglingFunctionCallAroundKeyword() {
        assertFail("1 + case when f(when 1, 2) then 1 else 2 end", 4, "unbalanced 'case'");
        assertFail("1 + case when f(a, b, c, end) then 1 end", 4, "unbalanced 'case'");
        assertFail("1 + case when x then f(1, 2, 3 then 4) end", 4, "unbalanced 'case'");
    }

    @Test
    public void testCaseDanglingOperatorAfterCase() {
        assertFail(
                "1 + case *x when 1 then 'a' when 2 then 'b' end",
                9,
                "too few arguments for '*' [found=1,expected=2]"
        );
    }

    @Test
    public void testCaseDanglingOperatorAfterElse() {
        assertFail(
                "1 + case x when 1 then 'a' when 2 then 'b' else * end",
                48,
                "too few arguments for '*' [found=0,expected=2]"
        );
    }

    @Test
    public void testCaseDanglingOperatorAfterEnd() {
        assertFail(
                "case x when 1 then 'a' when 2 then 'b' end &",
                43,
                "too few arguments for '&' [found=1,expected=2]"
        );
    }

    @Test
    public void testCaseDanglingOperatorAfterEndNested() {
        assertFail(
                "case x when 1 then case y when 2 then 'a' else 'b' end else 'c' end +",
                68,
                "too few arguments for '+' [found=1,expected=2]"
        );
    }

    @Test
    public void testCaseDanglingOperatorAfterThen() {
        assertFail(
                "1 + case x when 1 then +'a' when 2 then 'b' end",
                23,
                "too few arguments for '+' [found=1,expected=2]"
        );
    }

    @Test
    public void testCaseDanglingOperatorAfterWhen() {
        assertFail(
                "1 + case x when 1* then 'a' when 2 then 'b' end",
                17,
                "too few arguments for '*' [found=1,expected=2]"
        );
    }

    @Test
    public void testCaseDanglingWildcard() {
        // the wildcard replaces the 'case', so the error points at the keyword left without one
        assertFail("case.* when 1 then 2 end", 7, "unbalanced 'case'");
        assertFail("case.*(a, b, c, end)", 16, "unbalanced 'case'");
    }

    @Test
    public void testCaseInArithmetic() throws SqlException {
        x(" w1 1 + 10 = 'th1' w2 3 * 1 > 'th2' 0 case 5 * 1 +",
                "case" +
                        " when w1+1=10" +
                        " then 'th1'" +
                        " when w2*3>1" +
                        " then 'th2'" +
                        " else 0" +
                        " end * 5 + 1");
    }

    @Test
    public void testCaseInFunction() throws SqlException {
        x(
                "x y  a b + 10 > 'a' a b - 3 < 'b' 0 case 10 + z f *",
                "x*f(y,case when (a+b) > 10 then 'a' when (a-b)<3 then 'b' else 0 end + 10,z)"
        );
    }

    @Test
    public void testCaseKeywordAfterElse() {
        // only END follows the ELSE value; THEN there used to turn the ELSE into a WHEN
        assertFail("case when x then 1 else y then 2 end", 26, "'end' expected");
        assertFail("case when x then 1 else 2 when y then 3 end", 26, "'end' expected");
        assertFail("case when x then 1 else 2 else 3 end", 26, "'end' expected");
        assertFail("case x when 1 then 'a' else 2 then 'b' end", 30, "'end' expected");
        // a nested CASE has its own ELSE, and the outer one is still past its ELSE after it
        assertFail("case when x then case when y then 1 else 2 then 3 end end", 43, "'end' expected");
        assertFail("case when x then 1 else case when y then 2 end when z then 3 end", 47, "'end' expected");
    }

    @Test
    public void testCaseLikeSwitch() throws SqlException {
        x("x 1 'a' 2 'b' case", "case x when 1 then 'a' when 2 then 'b' end");
    }

    @Test
    public void testCaseLikeSwitchFunctionOperand() throws SqlException {
        // an operand that leaves nothing on the operator stack is still an operand
        x("x abs 1 'a' 'b' case", "case abs(x) when 1 then 'a' else 'b' end");
        x("x abs 1 'a' 'b' case", "case (abs(x)) when 1 then 'a' else 'b' end");
        x("x 1 'a' case", "case (x) when 1 then 'a' end");
        x("x int cast 1 'a' case", "case cast(x as int) when 1 then 'a' end");
        x("x y f 1 'a' case", "case f(x, y) when 1 then 'a' end");
        // a function call right after WHEN is still the searched form
        x(" x abs 1 = 'a' case", "case when abs(x) = 1 then 'a' end");
    }

    @Test
    public void testCaseLikeSwitchUnaryOperand() throws SqlException {
        // '-' and '~' right after CASE are unary, as they are after WHEN, THEN and ELSE
        x("x - 1 'a' case", "case -x when 1 then 'a' end");
        x("5 - 1 'a' case", "case -5 when 1 then 'a' end");
        x("x ~ 1 'a' case", "case ~x when 1 then 'a' end");
        x("x - 1 + 1 'a' case", "case -x + 1 when 1 then 'a' end");
        x("1 x - 2 'a' case -", "1 - case -x when 2 then 'a' end");
    }

    @Test
    public void testCaseLowercase() throws SqlException {
        x("10  w1 1 + 5 * 10 = 'th1' 1 - w2 3 * 1 > 'th2' 0 case 1 + *",
                "10*(CASE" +
                        " WHEN (w1+1)*5=10" +
                        " THEN 'th1'-1" +
                        " WHEN w2*3>1" +
                        " THEN 'th2'" +
                        " ELSE 0" +
                        " END + 1)");
    }

    @Test
    public void testCaseMisplacedElse() {
        assertFail(
                "case when x else y end",
                12,
                "'then' expected"
        );
    }

    @Test
    public void testCaseMissingArgInBraceQuery() throws Exception {
        // The listener of this class shows nothing when a CASE is emitted with more operands
        // than it was given; the tree a statement builds does. The CASE took a null operand,
        // then an operand of the expression around it, then one of the CASE around it, and
        // each statement failed with a NullPointerException at a different place.
        assertQuery("select case when () then 1 else 2 end from long_sequence(1)")
                .fails(20, "missing arguments");
        assertQuery("select (x) + case when x > 1 then () else 2 end from long_sequence(1)")
                .fails(37, "missing arguments");
        assertQuery("select case when x > 1 then case when (x = 1) then 'a' else () end when x > 2 then 'b' end from long_sequence(1)")
                .fails(63, "missing arguments");
        // the stray 'x' is the first error
        assertQuery("select case when 1 x > 1 then case when (x = 1) then 'a' else () end when x > 2 then 'b' end from long_sequence(1)")
                .fails(19, "'then' expected");
    }

    @Test
    public void testCaseMissingElseArg() {
        assertFail(
                "case when a > b then 1 else end",
                28,
                "missing arguments"
        );
    }

    @Test
    public void testCaseMissingElseArgInBrace() {
        // An empty brace delivers no value, the same as no brace at all.
        assertFail(
                "case when a > b then 1 else () end",
                31,
                "missing arguments"
        );
        assertFail(
                "case when a > b then 1 else (()) end",
                33,
                "missing arguments"
        );
        // The inner CASE fails at its own END.
        assertFail(
                "case when a then case when b then 1 else () end else 2 end",
                44,
                "missing arguments"
        );
    }

    @Test
    public void testCaseMissingThen() {
        assertFail(
                "case when x when y end",
                12,
                "'then' expected"
        );
    }

    @Test
    public void testCaseMissingThenArg() {
        assertFail(
                "case when a > b then else 2 end",
                21,
                "missing arguments"
        );
    }

    @Test
    public void testCaseMissingThenArgInBrace() {
        assertFail(
                "case when a > b then () else 2 end",
                24,
                "missing arguments"
        );
        // With no ELSE, END is the keyword that finds the value missing.
        assertFail(
                "f(case when a then () end, 2)",
                22,
                "missing arguments"
        );
    }

    @Test
    public void testCaseMissingThenBeforeEnd() {
        // END after a WHEN condition used to make the condition the ELSE value
        assertFail("case when x then 1 when y end", 26, "'then' expected");
        assertFail("case x when 1 then 'a' when 2 end", 30, "'then' expected");
    }

    @Test
    public void testCaseMissingWhen() {
        assertFail(
                "case then x end",
                5,
                "'when' expected"
        );
    }

    @Test
    public void testCaseMissingWhenArg() {
        assertFail(
                "case when then 1 else 2 end",
                10,
                "missing arguments"
        );
    }

    @Test
    public void testCaseMissingWhenArgInBrace() {
        assertFail(
                "case when () then 1 else 2 end",
                13,
                "missing arguments"
        );
        assertFail(
                "case a when () then 1 end",
                15,
                "missing arguments"
        );
        assertFail(
                "case when a > b then 1 when () then 2 end",
                31,
                "missing arguments"
        );
        // A brace that holds only a dot delivers no value either.
        assertFail(
                "1 + case when (.) then 1 end",
                18,
                "missing arguments"
        );
    }

    @Test
    public void testCaseNested() throws SqlException {
        x(" x 0 >  y 1 = 'a' 'b' case x 0 < 'c' case",
                "case when x > 0 then case when y = 1 then 'a' else 'b' end when x < 0 then 'c' end");
    }

    @Test
    public void testCaseOperandEndsInBracketOrEnd() throws SqlException {
        x("b true 'x' 'y' case", "case (b) when true then 'x' else 'y' end");
        x("i 1 > false 'big' 'small' case", "case (i > 1) when false then 'big' else 'small' end");
        x("i abs 1 'one' 'other' case", "case abs(i) when 1 then 'one' else 'other' end");
        x("n 0 coalesce 0 'null' 'set' case", "case coalesce(n, 0) when 0 then 'null' else 'set' end");
        x(" b true false case true 'x' 'y' case", "case case when b then true else false end when true then 'x' else 'y' end");
        x("i 1 + 2 'two' case", "case (i) + 1 when 2 then 'two' end");
    }

    @Test
    public void testCaseOperandInEmptyBrace() {
        assertFail("case () when 1 then 2 end", 8, "missing arguments");
        assertFail("1 + case (()) when 1 then 2 end", 14, "missing arguments");
    }

    @Test
    public void testCaseOperandIsSubQuery() throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final ExpressionNode node = compiler.testParseExpression("case (select 1) when 1 then 'one' else 'other' end", QueryModel.FACTORY.newInstance());
            sink.clear();
            node.toSink(sink);
            TestUtils.assertEquals("switch((select-virtual 1 1 from (long_sequence(1))), 1, 'one', 'other')", sink);
        }
    }

    @Test
    public void testCastToGeoHashRendersParsableText() throws SqlException {
        final String[][] cases = {
                {"x::geohash(5c)", "x::geohash(5c)"},
                {"x::GEOHASH(30b)", "x::GEOHASH(30b)"},
                {"cast('u33d8' as geohash(1c))", "'u33d8'::geohash(1c)"},
                {"(x + 1)::geohash(60b)", "(x + 1)::geohash(60b)"},
                {"x::geohash(5c)::string", "x::geohash(5c)::string"}
        };
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            for (String[] c : cases) {
                sink.clear();
                compiler.parseExpression(c[0]).toSink(sink);
                TestUtils.assertEquals(c[0], c[1], sink);
                final String rendered = sink.toString();
                sink.clear();
                compiler.parseExpression(rendered).toSink(sink);
                TestUtils.assertEquals(c[0], c[1], sink);
            }
        }
    }

    @Test
    public void testSqlRenderingKeepsTheQuotesOfNames() throws SqlException {
        // the expression, its SQL rendering, and its display rendering, which stays unquoted
        final String[][] cases = {
                {"x", "x", "x"},
                {"\"x\"", "\"x\"", "x"},
                {"\"l l\" + 1", "\"l l\" + 1", "l l + 1"},
                {"ts::long + \"l[\"", "ts::long + \"l[\"", "ts::long + l["},
                {"\"select\" = \"null\"", "\"select\" = \"null\"", "select = null"},
                {"\"#u33d\" + \"@c\" + \"$1\" + \"1x\"", "\"#u33d\" + \"@c\" + \"$1\" + \"1x\"", "#u33d + @c + $1 + 1x"},
                {"\"a.b\"", "\"a.b\"", "a.b"},
                {"t.\"l l\"", "\"t\".\"l l\"", "t.l l"},
                {"t.x", "\"t\".\"x\"", "t.x"},
                {"\"my t\".x", "\"my t\".\"x\"", "my t.x"},
                {"\"select\".\"null\"", "\"select\".\"null\"", "select.null"},
                {"\"a.b\".x", "\"a.b\".\"x\"", "\"a.b\".x"},
                {"a.b.x", "a.b.\"x\"", "a.b.x"},
                {"f(\"a b\", x)", "f(\"a b\", x)", "f(a b, x)"},
                {"\"a b\" in ('x', 'y')", "\"a b\" in ('x', 'y')", "a b in ('x', 'y')"},
                {"\"a b\"::geohash(5c)", "\"a b\"::geohash(5c)", "a b::geohash(5c)"},
                {"t.\"x.y\"", "t.\"x.y\"", "t.\"x.y\""},
                {"(\"a b\" + 1) * 2", "(\"a b\" + 1) * 2", "(a b + 1) * 2"},
                {"2 * (\"a b\" + 1)", "2 * (\"a b\" + 1)", "2 * (a b + 1)"},
                {"(\"a b\" + 1)::long", "(\"a b\" + 1)::long", "(a b + 1)::long"},
                {"\"a b\"[1]", "\"a b\"[1]", "a b[1]"},
                {"ARRAY[\"a b\", 1]", "ARRAY[\"a b\", 1]", "ARRAY[a b, 1]"},
                {"case when \"a b\" > 0 then \"c d\" end", "case when \"a b\" > 0 then \"c d\" end", "case when a b > 0 then c d end"},
                {"case when \"a b\" > 0 then \"c d\" else \"e f\" end", "case when \"a b\" > 0 then \"c d\" else \"e f\" end", "case when a b > 0 then c d else e f end"},
                {"case when \"a\" > 0 then 1 when \"b c\" > 0 then 2 end", "case when \"a\" > 0 then 1 when \"b c\" > 0 then 2 end", "case when a > 0 then 1 when b c > 0 then 2 end"},
                {"(case when \"a b\" > 0 then 1 end)::long", "(case when \"a b\" > 0 then 1 end)::long", "(case when a b > 0 then 1 end)::long"},
                {"(\"a b\" between 1 and 2)::string", "(\"a b\" between (1, 2))::string", "(a b between (1, 2))::string"},
                {"ab(\"a b\", 1)", "ab(\"a b\", 1)", "ab(a b, 1)"}
        };
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            for (String[] c : cases) {
                final ExpressionNode node = compiler.parseExpression(c[0]);
                sink.clear();
                node.toSink(sink);
                TestUtils.assertEquals(c[0], c[2], sink);
                sink.clear();
                node.toSqlSink(sink);
                TestUtils.assertEquals(c[0], c[1], sink);
                // the parse reuses the compiler's nodes and tokens, so the reparsed tree is compared by its renderings
                final ExpressionNode reparsed = compiler.parseExpression(c[1]);
                sink.clear();
                reparsed.toSqlSink(sink);
                TestUtils.assertEquals(c[0], c[1], sink);
                sink.clear();
                reparsed.toSink(sink);
                TestUtils.assertEquals(c[0], c[2], sink);
            }
        }
    }

    @Test
    public void testCaseUnbalanced() {
        assertFail(
                "case when x then y",
                0,
                "unbalanced 'case'"
        );
    }

    @Test
    public void testCaseWhenOutsideOfCase() throws SqlException {
        x("when 1 + 10 >",
                "when + 1 > 10"
        );
    }

    @Test
    public void testCaseWithArithmetic() throws SqlException {
        x(" w1 1 + 10 = 'th1' w2 3 * 1 > 'th2' 0 case",
                "case" +
                        " when w1+1=10" +
                        " then 'th1'" +
                        " when w2*3>1" +
                        " then 'th2'" +
                        " else 0" +
                        " end");
    }

    @Test
    public void testCaseWithBraces() throws SqlException {
        x("10  w1 1 + 5 * 10 = 'th1' 1 - w2 3 * 1 > 'th2' 0 case 1 + *",
                "10*(case" +
                        " when (w1+1)*5=10" +
                        " then 'th1'-1" +
                        " when w2*3>1" +
                        " then 'th2'" +
                        " else 0" +
                        " end + 1)");
    }

    @Test
    public void testCaseWithCast() throws SqlException {
        x("1 int cast 1 'th1' 2 'th2' 0 case 5 * 1 +",
                "case (cast(1 as int))" +
                        " when 1" +
                        " then 'th1'" +
                        " when 2" +
                        " then 'th2'" +
                        " else 0" +
                        " end * 5 + 1");
    }

    @Test
    public void testCaseWithDanglingCast() {
        assertFail(
                "case (cast 1 as int)",
                11,
                "dangling expression"
        );
    }

    @Test
    public void testCaseWithDotDereference() throws SqlException {
        x(" a b . b c . 1 + b c . - case",
                "case when (a).b then (b).c + 1 else -(b).c end");
    }

    @Test
    public void testCaseWithDoublePrecisionCast() throws SqlException {
        x(" x 0 > x double cast case", "case when x > 0 then cast(x as double precision) end");
        x(" x double cast 0 > 1 case", "case when cast(x as double precision) > 0 then 1 end");
    }

    @Test
    public void testCaseWithExtract() throws SqlException {
        // WHEN condition
        x(" day ts extract 5 > 'a' 'b' case", "case when extract(day from ts) > 5 then 'a' else 'b' end");
        x(" day ts extract 1 - 7 % 5 6 in 'a' 'b' case",
                "case when (extract(day from ts) - 1) % 7 in (5, 6) then 'a' else 'b' end");
        // THEN and ELSE values
        x(" x 0 > day ts extract year ts extract case", "case when x > 0 then extract(day from ts) else extract(year from ts) end");
        // operand of the simple CASE
        x("day ts extract 5 'a' case", "case extract(day from ts) when 5 then 'a' end");
        // nested CASE
        x(" x 0 >  hour ts extract 1 = 'a' case case",
                "case when x > 0 then case when extract(hour from ts) = 1 then 'a' end end");
        // quoted part
        x(" 'day' ts extract 5 > 1 case", "case when extract('day' from ts) > 5 then 1 end");
    }

    @Test
    public void testCaseWithExtractErrors() {
        assertFail("case when extract(foo from ts) > 1 then 1 end", 18, "unsupported timestamp part: foo");
        assertFail("case when extract(day from from ts) > 1 then 1 end", 27, "Unnecessary `from`. Typo?");
        assertFail("case when extract(from ts) > 1 then 1 end", 18, "Huh? What would you like to extract?");
        assertFail("case when extract(1+1 from ts) > 1 then 1 end", 20, "we expect timestamp part here");
    }

    @Test
    public void testCaseWithOuterBraces() throws SqlException {
        x("10  w1 1 + 10 = 'th1' w2 3 * 1 > 'th2' 0 case 1 + *",
                "10*(case" +
                        " when w1+1=10" +
                        " then 'th1'" +
                        " when w2*3>1" +
                        " then 'th2'" +
                        " else 0" +
                        " end + 1)");
    }

    @Test
    public void testCaseWithStrayWord() {
        // a word after a completed operand inside CASE is not taken for a column; the error
        // names the keywords the CASE takes at that point
        assertFail("case x y when 1 then 2 end", 7, "'when' expected");
        assertFail("case when x y then 1 end", 12, "'then' expected");
        assertFail("case when x from y then 1 end", 12, "'then' expected");
        assertFail("case when x then 1 y end", 19, "'when', 'else' or 'end' expected");
        assertFail("case when x then 1 else 2 y", 26, "'end' expected");
        assertFail("case when x then case when y then 1 z end end", 36, "'when', 'else' or 'end' expected");
        // a stray word after an ELSE value asks for END, after a nested CASE and inside one
        assertFail("case when x then 1 else case when y then 2 end z end", 47, "'end' expected");
        assertFail("case when x then case when y then 1 else 2 z end end", 43, "'end' expected");
        // inside a bracket the bracket's own rule applies
        assertFail("case when f(x y) then 1 end", 14, "dangling literal");
    }

    @Test
    public void testCaseWithTimestampWithTimeZoneCast() throws SqlException {
        x(" x 0 > '2021-12-31 15:15:51.663+00:00' timestamp cast case",
                "case when x > 0 then cast('2021-12-31 15:15:51.663+00:00' as timestamp with time zone) end");
    }

    @Test
    public void testCastDecimalInvalidPrecision() {
        assertFail("cast('123.45' as DECIMAL(abc))",
                25,
                "Invalid decimal type. The precision ('abc') must be a number");
    }

    @Test
    public void testCastDecimalMissingPrecision() {
        assertFail("cast('123.45' as DECIMAL())",
                25,
                "Invalid decimal type. The precision is missing");
    }

    @Test
    public void testCastDecimalWithPrecision() throws SqlException {
        x("'123.45' DECIMAL_10 cast", "cast('123.45' as DECIMAL(10))");
    }

    @Test
    public void testCastDecimalWithPrecisionAndScale() throws SqlException {
        x("'123.45' DECIMAL_10_2 cast", "cast('123.45' as DECIMAL(10,2))");
    }

    @Test
    public void testCastDecimalWithSpaces() throws SqlException {
        x("'123.45' DECIMAL_10_2 cast", "cast('123.45' as DECIMAL ( 10 , 2 ))");
    }

    @Test
    public void testCastFunctionCall() throws SqlException {
        x("1 10 20 30 f + short cast", "cast(1+f(10,20,30) as short)");
    }

    @Test
    public void testCastFunctionCallMultiSpace() throws SqlException {
        x("1 10 20 30 f + short cast", "cast\t --- this is a comment\n\n(1+f(10,20,30) as short\n)");
    }

    @Test
    public void testCastFunctionWithLambda() throws SqlException {
        x(" (select-choose a, b, c from (x)) f long cast", "cast(f(select a,b,c from x) as long)");
    }

    @Test
    public void testCastFunctionWithLambdaMultiSpaceNewlineAndComment() throws SqlException {
        x(" (select-choose a, b, c from (x)) f long cast", "cast    --- this is a comment\n\n(f(select a,b,c from x) as long\n)");
    }

    @Test
    public void testCastGeoHashCastMissingSize1() {
        assertFail("cast('sp052w92' as geohash())",
                27,
                "invalid GEOHASH, invalid type precision");
    }

    @Test
    public void testCastGeoHashCastMissingSize2() {
        assertFail("cast('sp052w92' as geohash)",
                19,
                "unsupported cast");
    }

    @Test
    public void testCastGeoHashCastMissingSize3() {
        assertFail("cast('sp052w92' as geohash(21b)",
                4,
                "unbalanced (");
    }

    @Test
    public void testCastGeoHashCastMissingSize6() {
        assertFail("cast('sp052w92' as geohash(8c",
                27,
                "invalid GEOHASH, missing ')'");
    }

    @Test
    public void testCastGeoHashCastStrWithBitsPrecision() throws SqlException {
        x("'sp052w92' geohash60b cast", "cast('sp052w92' as geohash(60b))");
    }

    @Test
    public void testCastGeoHashCastStrWithCharsPrecision() throws SqlException {
        x("'sp052w92' geohash6c cast", "cast('sp052w92' as geohash(6c))");
    }

    @Test
    public void testCastLambda() throws SqlException {
        x(" (select-choose a, b, c from (x)) 1 + long cast", "cast((select a,b,c from x)+1 as long)");
    }

    @Test
    public void testCastLambda2() throws SqlException {
        x(" (select-choose a, b, c from (x)) long cast", "cast((select a,b,c from x) as long)");
    }

    @Test
    public void testCastLambdaWithAs() throws SqlException {
        x(" (select-choose x y from (tab)) fun short cast", "cast(fun(select x as y from tab order by x) as short)");
    }

    @Test
    public void testCastLowercase() throws SqlException {
        x("10 short cast", "CAST(10 AS short)");
    }

    @Test
    public void testCastMissingExpression() {
        assertFail("cast(as short)",
                0,
                "too few arguments for 'cast'");
    }

    @Test
    public void testCastMissingType() {
        assertFail("cast(1 as)",
                0,
                "too few arguments for 'cast'"
        );
    }

    @Test
    public void testCastMissingType2() {
        assertFail("cast(1 as 1)",
                10,
                "type definition is expected"
        );
    }

    @Test
    public void testCastMissingType3() {
        assertFail("cast(1 as cursor)",
                10,
                "unsupported cast"
        );
    }

    @Test
    public void testCastNested() throws SqlException {
        x("1 long cast short cast", "cast(cast(1 as long) as short)");
    }

    @Test
    public void testCastNoAs() {
        assertFail("cast(1) + 1",
                6,
                "'as' missing");
    }

    @Test
    public void testCastNoAs2() {
        assertFail("cast(1)",
                6,
                "'as' missing");
    }

    @Test
    public void testCastNoAs3() {
        assertFail("cast(cast(1 as short))",
                21,
                "'as' missing");
    }

    @Test
    public void testCastNoAs4() {
        assertFail("cast(cast(1) as short)",
                11,
                "'as' missing");
    }

    @Test
    public void testCastSimple() throws SqlException {
        x("10 short cast", "cast(10 as short)");
    }

    @Test
    public void testCastTargetMustBeTypeName() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("SELECT 1 :: abs(1)").fails(12, "type definition is expected");
            assertQuery("SELECT 1 :: (1 + 2)").fails(12, "type definition is expected");
            assertQuery("SELECT 1 :: (1, 2)").fails(12, "type definition is expected");
            assertQuery("SELECT 1 :: (SELECT 1)").fails(12, "type definition is expected");
            assertQuery("SELECT 1 :: now()").fails(12, "type definition is expected");
            assertQuery("SELECT 1 :: 'int'").fails(12, "type definition is expected");
            assertQuery("SELECT 1 :: 1").fails(12, "type definition is expected");
            assertQuery("SELECT 1 :: true").fails(12, "type definition is expected");
            assertQuery("SELECT 1 :: [1]").fails(12, "type definition is expected");
            assertQuery("SELECT 1 :: x").fails(12, "unsupported cast");
            assertQuery("SELECT 1 :: $1").fails(12, "unsupported cast");
        });
    }

    @Test
    public void testCastAsAcceptsPgTypeAliases() throws Exception {
        assertQuery("""
                SELECT CAST(1 AS float8) a, CAST(1 AS int4) b, CAST(1 AS int8) c, CAST(1 AS int2) d, CAST(1 AS float4) e,
                CAST(1 AS float8[]) f, CAST(1 AS "int") g, CAST(1 / 3.0 AS float) h, (1 / 3.0)::float i, CAST('pg_class' AS regclass) j
                """)
                .expectSize()
                .returns("""
                        a\tb\tc\td\te\tf\tg\th\ti\tj
                        1.0\t1\t1\t1\t1.0\t[1.0]\t1\t0.33333334\t0.3333333333333333\t1259
                        """);
    }

    @Test
    public void testCastTargetTypeNames() throws Exception {
        assertQuery("""
                SELECT 1::geohash(4c) g, 1::decimal(5, 2) d, 1::double precision p, 1::"int" i, 1::float8 f, '1'::numeric::decimal(5, 2) n
                """)
                .expectSize()
                .returns("""
                        g\td\tp\ti\tf\tn
                        0001\t1.00\t1.0\t1\t1.0\t1.00
                        """);
    }

    @Test
    public void testCastToArrayType() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("SELECT 1::double[] a, 1::double[][] b, CAST(2 AS double[]) c")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            [1.0]\t[[1.0]]\t[2.0]
                            """);
            assertQuery("SELECT 1::int[]").fails(10, "unsupported array element type [type=INT]");
            assertQuery("SELECT CAST(1 AS int[])").fails(17, "unsupported array element type [type=INT]");
            assertQuery("SELECT null::long[][]").fails(13, "unsupported array element type [type=LONG]");
        });
    }

    @Test
    public void testCastTooManyArgs() {
        assertFail(
                "cast(10,20 as short)",
                7,
                "',' is not expected here"
        );
    }

    @Test
    public void testCastTooManyArgs2() {
        assertFail(
                "cast(10 as short, double)",
                16,
                "',' is not expected here"
        );
    }

    @Test
    public void testCommaExit() throws Exception {
        x("a b x y b z c * +", "a + b * c(b(x,y),z),");
    }

    @Test
    public void testComplexUnary1() throws Exception {
        x("4 x y c - ^", "4^-c(x,y)");
    }

    @Test
    public void testComplexUnary2() throws Exception {
        x("a - b ^", "-a^b");
    }

    @Test
    public void testCorrectPrecedenceOfBasicOps() throws Exception {
        x("a ~ b ^ c d & |", "~a^b|c&d");
        x("1 2 4 & |", "1|2&4");
        x("1 - 1 in not", "-1 not in (1)");
        x("'1' '2' || '12' in not", "'1' || '2' not in ('12')");
        x("'1' '2' || '12' in not", "not '1' || '2' in ('12')");
        x("true true false and or", "true or true and false");
        x("1 2 | 3 in", "1 | 2 IN 3");
        x("1 1 in not true =", "1 not in (1) = true");
        x("a b ^ c ^", "a^b^c");
    }

    @Test
    public void testCountDistinctRewrites() throws SqlException {
        x("foo count_distinct", "count_distinct(foo)");
        x("foo count_distinct", "count(distinct foo)");

        x("1 1 + count_distinct", "count_distinct(1+1)");
        x("1 1 + count_distinct", "count(distinct 1+1)");

        x("bar foo count_distinct", "count_distinct(foo(bar))");
        x("bar foo count_distinct", "count(distinct foo(bar))");

        x("bar foo count_distinct varchar cast", "cast (count_distinct(foo(bar)) as varchar)");
        x("bar foo count_distinct varchar cast", "cast (count(distinct foo(bar)) as varchar)");

        // check distinct works as a column name when quoted
        x("distinct count varchar cast", "cast (count(\"distinct\") as varchar)");
        // it works with multiple arguments too
        x("distinct foo count", "count(\"distinct\", foo)");
        // not written when count is not a function
        x("count distinct foo", "foo(count, distinct)");
        x("distinctnot count", "count(distinctnot)");
        x("bar count distinct foo", "foo(bar, count, distinct)");
        x("count bar distinct foo", "foo(bar(count), distinct)");

        assertFail("count(distinct *)", 6, "count(distinct *) is not supported");
        assertFail("count(distinct ", 6, "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"distinct\"");
        assertFail("notcount(distinct foo)", 18, "dangling literal");
        assertFail("count(distinct(foo, bar))", 23, "count distinct aggregation supports a single column only");
        assertFail("count(DISTINCT(foo, bar))", 23, "count distinct aggregation supports a single column only");
        assertFail("count(distinct (foo, bar))", 24, "count distinct aggregation supports a single column only"); // with an extra space
        assertFail("count(DiSTiNcT (foo, bar))", 24, "count distinct aggregation supports a single column only"); // with an extra space
        assertFail("count(distinct(foo, bar, foobar))", 31, "count distinct aggregation supports a single column only");
        assertFail("count(distinct(foo, bar, foobar, 1+1))", 36, "count distinct aggregation supports a single column only");
        assertFail("count(Distinct(foo, bar, foobar, 1+1))", 36, "count distinct aggregation supports a single column only");
        assertFail("count(distinct))", 6, "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"distinct\"");
    }

    @Test
    public void testCountStar() throws SqlException {
        x("* count", "count(*)");
    }

    @Test
    public void testCountStarAfterOperator() throws SqlException {
        x("2 * count *", "2 * count(*)");
    }

    @Test
    public void testCountStarNestedInFunction() throws SqlException {
        x("* count 5 coalesce", "coalesce(count(*), 5)");
    }

    @Test
    public void testCountStarRepeated() throws SqlException {
        x("* count * count +", "count(*) + count(*)");
    }

    @Test
    public void testCountStarWhitespace() throws SqlException {
        x("* count 5 coalesce", "coalesce(count( * ), 5)");
    }

    @Test
    public void testDanglingExpression() {
        assertFail(
                "(.*10)",
                3,
                "dangling expression"
        );
    }

    @Test
    public void testDecimalCast() throws SqlException {
        x("'123.456' decimal cast", "cast('123.456' as decimal)");
    }

    @Test
    public void testDecimalDifferentPrecision() throws SqlException {
        x("DECIMAL_15", "DECIMAL(15)");
    }

    @Test
    public void testDecimalEmptyParentheses() {
        assertFail("DECIMAL()",
                8,
                "Invalid decimal type. The precision is missing");
    }

    @Test
    public void testDecimalEmptyScale() {
        assertFail("DECIMAL(10,)",
                11,
                "Invalid decimal type. The scale (')') must be a number");
    }

    @Test
    public void testDecimalFailInvalidPrecision() {
        assertFail("DECIMAL(abc)",
                8,
                "Invalid decimal type. The precision ('abc') must be a number");
    }

    @Test
    public void testDecimalFailInvalidScale() {
        assertFail("DECIMAL(10,xyz)",
                11,
                "Invalid decimal type. The scale ('xyz') must be a number");
    }

    @Test
    public void testDecimalMaxPrecision() throws SqlException {
        x("DECIMAL_76", "DECIMAL(76)");
    }

    @Test
    public void testDecimalMaxPrecisionAndScale() throws SqlException {
        x("DECIMAL_76_76", "DECIMAL(76,76)");
    }

    @Test
    public void testDecimalMissingPrecision() {
        assertFail("DECIMAL(",
                7,
                "Invalid decimal type. The precision is missing");
    }

    @Test
    public void testDecimalMissingScale() {
        assertFail("DECIMAL(10,",
                10,
                "Invalid decimal type. The scale is missing");
    }

    @Test
    public void testDecimalPrecisionAndScale() throws SqlException {
        x("DECIMAL_10_2", "DECIMAL(10,2)");
    }

    @Test
    public void testDecimalPrecisionAndScaleWithSpaces() throws SqlException {
        x("DECIMAL_10_2", "DECIMAL(10, 2)");
    }

    @Test
    public void testDecimalPrecisionOnly() throws SqlException {
        x("DECIMAL_10", "DECIMAL(10)");
    }

    @Test
    public void testDecimalUnbalancedParentheses() {
        assertFail("DECIMAL(10",
                8,
                "Invalid decimal type. Missing ')'");
    }

    @Test
    public void testDecimalWithExtraSpaces() throws SqlException {
        x("DECIMAL_10_2", "DECIMAL ( 10 , 2 )");
    }

    @Test
    public void testDecimalWithNewlines() throws SqlException {
        x("DECIMAL_10_2", """
                 DECIMAL\r
                  (
                 10
                ,
                 2
                       ) \s""");
    }

    @Test
    public void testDecimalZeroScale() throws SqlException {
        x("DECIMAL_10_0", "DECIMAL(10,0)");
    }

    @Test
    public void testDigitDigit() throws SqlException {
        x("4", "4  5");
    }

    @Test
    public void testDigitDotSpaceDigit() throws SqlException {
        x("4.", "4. 5");
    }

    @Test
    public void testDotDereference() throws SqlException {
        x("a.b n .", "(a.b).n");
    }

    @Test
    public void testDotDereferenceDanglingOperator() {
        // The member access used to count one operand more than it delivered, so an operator
        // with an operand missing passed the operand check after it.
        assertFail("(a).b +", 6, "too few arguments for '+' [found=1,expected=2]");
        assertFail("a = (b).c and", 10, "too few arguments for 'and' [found=1,expected=2]");
        // Inside a CASE the operator took the operand of the WHEN before it.
        assertFail("case when a then (b).c + else 1 end", 23, "too few arguments for '+' [found=1,expected=2]");
    }

    @Test
    public void testDotDereferenceEmptyBrace() throws Exception {
        // The access had no value to read: the statement built a `.` with a null operand and
        // failed with a NullPointerException.
        assertQuery("select ().x from long_sequence(1)")
                .fails(10, "too few arguments for '.' [found=1,expected=2]");
        assertFail("().b", 3, "too few arguments for '.' [found=1,expected=2]");
        assertFail("case when a then ().b else 1 end", 20, "too few arguments for '.' [found=1,expected=2]");
    }

    @Test
    public void testDotDereferenceExpression() throws SqlException {
        x("u a.z c . =", "u = (a.z).c");
    }

    @Test
    public void testDottedNameAfterOperatorFailsCleanly() {
        // A dotted name whose qualifier is a pending operator (not an identifier) used to
        // blow up with an internal ClassCastException, e.g. the demo-box scanner probes
        // "tables()/.env" and "tables()/.git/HEAD" (parsed as the division tables() / .env).
        // It must now fail with a clean SqlException instead.
        assertFail("tables()/.env", 10, "'.' is unexpected here");
        assertFail("tables()/.git/HEAD", 10, "'.' is unexpected here");
        assertFail("tables() / .env", 12, "'.' is unexpected here");
        assertFail("1/.env", 3, "'.' is unexpected here");
    }

    @Test
    public void testDotDereferenceFunction() throws SqlException {
        x("a.b 1 2 3 f .", "(a.b).f(1,2,3)");
    }

    @Test
    public void testDotDereferenceLiteralCase() {
        assertFail("(a.b).case",
                6,
                "'case' is not allowed here"
        );
    }

    @Test
    public void testDotDereferenceLiteralCast() {
        assertFail("(a.b).cast(s as int)",
                6,
                "'cast' is not allowed here"
        );
    }

    @Test
    public void testDotDereferenceLiteralConst() {
        assertFail("(a.b).true",
                6,
                "constant is not allowed here"
        );
    }

    @Test
    public void testDotDereferenceNumericConst() {
        assertFail("(a.b).10.1",
                6,
                "constant is not allowed here"
        );
    }

    @Test
    public void testDotDereferenceStrConst() {
        assertFail("(a.b).'ok'",
                6,
                "constant is not allowed here"
        );
    }

    @Test
    public void testDotDereferenceTooMany() {
        assertFail("(a.b)..",
                6,
                "too many dots"
        );
    }

    @Test
    public void testDotLiterals() throws SqlException {
        x("x.y", "\"x\".\"y\"");
    }

    @Test
    public void testDotLiteralsQuotedUnquoted() throws SqlException {
        x("x.y", "\"x\".y");
    }

    @Test
    public void testDotLiteralsUnquoted() throws SqlException {
        x("x.y", "x.y");
    }

    @Test
    public void testDotLiteralsUnquotedQuoted() throws SqlException {
        x("x.y", "x.\"y\"");
    }

    @Test
    public void testDotLiteralsUnquotedQuotedWithEscapedQuote() throws SqlException {
        x("x.y\"\"z", "x.\"y\"\"z\"");
    }

    @Test
    public void testDotSpaceStarExpression() throws SqlException {
        x("a. *", "a. * 3");
    }

    @Test
    public void testDotStar() throws SqlException {
        x("a.*", "a.*");
    }

    @Test
    public void testDoubleArrayDereference() throws SqlException {
        x("f a j [] []", "f()[a[j]]");
    }

    @Test
    public void testDoubleParenthesis() {
        assertFail(
                "a(i)(o)",
                4,
                "not a function call"
        );
    }

    @Test
    public void testExpectQualifier() {
        assertFail(".a",
                1,
                "qualifier expected"
        );
    }

    @Test
    public void testExprCompiler() throws Exception {
        x("a c 0 9 8 d z f + 1 2 3 4 x +", "a+f(c,d(0,9,8),z)+x(1,2,3,4)");
    }

    @Test
    public void testExtractGeoHashBitsSuffixNoSuffix() throws SqlException {
        for (String tok : new String[]{"#", "#/", "#p", "#pp", "#ppp", "#0", "#01", "#001"}) {
            assertEquals(
                    Numbers.encodeLowHighShorts((short) 0, (short) (5 * (tok.length() - 1))),
                    ExpressionParser.extractGeoHashSuffix(0, tok));
        }
        for (String tok : new String[]{"#/x", "#/1x", "#/x1", "#/xx", "#/-1",}) {
            Assert.assertThrows("[0] invalid bits size for GEOHASH constant",
                    SqlException.class, () -> ExpressionParser.extractGeoHashSuffix(0, tok));
        }
    }

    @Test
    public void testExtractGeoHashBitsSuffixValid() throws SqlException {
        for (int bits = 1; bits < 10; bits++) {
            assertEquals(
                    Numbers.encodeLowHighShorts((short) 2, (short) bits),
                    ExpressionParser.extractGeoHashSuffix(0, "#/" + bits)); // '/d'
        }
        for (int bits = 1; bits < 10; bits++) {
            assertEquals(
                    Numbers.encodeLowHighShorts((short) 3, (short) bits),
                    ExpressionParser.extractGeoHashSuffix(0, "#/0" + bits)); // '/0d'
        }
        for (int bits = 10; bits <= 60; bits++) {
            assertEquals(
                    Numbers.encodeLowHighShorts((short) 3, (short) bits),
                    ExpressionParser.extractGeoHashSuffix(0, "#/" + bits)); // '/dd'
        }
    }

    @Test
    public void testExtractGeoHashBitsSuffixZero() {
        Assert.assertThrows("", SqlException.class, () -> ExpressionParser.extractGeoHashSuffix(0, "#/0"));
        Assert.assertThrows("", SqlException.class, () -> ExpressionParser.extractGeoHashSuffix(0, "#/00"));
    }

    @Test
    public void testFloatLiteralScientific() throws Exception {
        x("1.234e-10", "1.234e-10");
        x("1.234E-10", "1.234E-10");
        x("1.234e+10", "1.234e+10");
        x("1.234E+10", "1.234E+10");
        x("1.234e10", "1.234e10");
        x("1.234E10", "1.234E10");
        x(".234e-10", ".234e-10");
        x(".234E-10", ".234E-10");
        x(".234e+10", ".234e+10");
        x(".234E+10", ".234E+10");
        x(".234e10", ".234e10");
        x(".234E10", ".234E10");
        x(" i .1e-3 < 90 100 case", "case when i < .1e-3 then 90 else 100 end");
        x(" i .1e+3 < 90 100 case", "case when i < .1e+3 then 90 else 100 end");
        x(" i 0.1e-3 < 90 100 case", "case when i < 0.1e-3 then 90 else 100 end");
        x(" i 0.1e+3 < 90 100 case", "case when i < 0.1e+3 then 90 else 100 end");
    }

    @Test
    public void testFloatQualifier() throws SqlException {
        x("'NaN' float ::", "'NaN'::float");
    }

    @Test
    public void testFloatingPointNumber() throws SqlException {
        x("5.90", "5.90");
    }

    @Test
    public void testFloatingPointNumberLeadingDot() throws SqlException {
        x(".199093", ".199093");
    }

    @Test
    public void testFunctionArrayArg() throws SqlException {
        x("a b i [] c i [] func j []", "func(a,b[i],c[i])[j]");
    }

    @Test
    public void testFunctionArrayDereference() throws SqlException {
        x("func i []", "func()[i]");
    }

    @Test
    public void testFunctionCallOnFloatingPointValues() throws SqlException {
        x("1.2 .092 1990. f", "f(1.2,.092,1990.)");
    }

    @Test
    public void testFunctionCallOnFloatingPointValues2() throws SqlException {
        x(".25 .092 1990. f", "f(.25,.092,1990.)");
    }

    @Test
    public void testFunctionStar() {
        assertFail("fun(*)", 4, "too few arguments");
    }

    @Test
    public void testFunctionWithArgsArrayDereference() throws SqlException {
        x("1 a b func i []", "func(1,a,b)[i]");
    }

    @Test
    public void testGeoHash1() throws SqlException {
        x("geohash6c", "geohash(6c)");
    }

    @Test
    public void testGeoHash2() throws SqlException {
        x("geohash31b", "geohash(31b)");
    }

    @Test
    public void testGeoHash3() throws SqlException {
        x("GEOHASH", "GEOHASH");
    }

    @Test
    public void testGeoHash4() throws SqlException {
        x("geohash6c", """
                geohash ( 6c\
                -- this is a comment, as you can see\
                
                
                \r)""");
    }

    @Test
    public void testGeoHash5() throws SqlException {
        x("geohash6c", """
                 geohash\r
                  (
                 6c
                -- this is a comment, as you can see\
                
                
                \r)-- my tralala""");
    }

    @Test
    public void testGeoHashConstantNotValid() {
        assertFail("#sp052w92p1p8/", 13, "missing bits size for GEOHASH constant");
        assertFail("#sp052w92p1p8/x", 14, "missing bits size for GEOHASH constant");
        assertFail("#sp052w92p1p8/xx", 14, "missing bits size for GEOHASH constant");
        assertFail("#sp052w92p1p8/1x", 14, "missing bits size for GEOHASH constant");
        assertFail("#sp052w92p1p8/x1", 14, "missing bits size for GEOHASH constant");
    }

    @Test
    public void testGeoHashConstantValid() throws SqlException {
        x("#sp052w92p1p8/7", """
                 #sp052w92p1p8\r
                  / 7
                 6c
                -- this is a comment, as you can see\
                
                
                \r-- my tralala""");
        x("#sp052w92p1p8/7", "#sp052w92p1p8 / 7");
        x("#sp052w92p1p8", "#sp052w92p1p8");
        x("#sp052w92p1p8/0", "#sp052w92p1p8 / 0"); // valid at the expression level
        x("#sp052w92p1p8/61", "#sp052w92p1p8 / 61"); // valid at the expression level
    }

    @Test
    public void testGeoHashFail1() {
        assertFail("GEOHASH(",
                7,
                "invalid GEOHASH, invalid type precision");
    }

    @Test
    public void testGeoHashFail2() {
        assertFail("GEOHASH()",
                8,
                "invalid GEOHASH, invalid type precision");
    }

    @Test
    public void testIn() throws Exception {
        x("a b c in", "a in (b,c)");
    }

    @Test
    public void testInAll() throws Exception {
        // ALL is the whole right operand of IN, and the IN goes out as a function of its left
        // operand alone, in any letter case and with a comment in between
        x("a in:all", "a in all");
        x("a in:all", "a IN ALL");
        x("a in:all", "a In /* every value */ aLL");
        x("a in:all", "(a in all)");
        x("a in:all f", "f(a in all)");
        x("a b in:all f", "f(a, b in all)");
        x("a in:all not", "a not in all");
        x("a in:all not", "not a in all");
        x("a in:all b 1 = and", "a in all and b = 1");
        x("a in:all b in:all or", "a in all or b in all");
        x("a 1 + in:all", "a + 1 in all");
        // IN binds tighter than =, and ALL ends the operand of IN, so an operator after it takes
        // the whole IN as its left operand
        x("x 1 in:all =", "x = 1 in all");
        x("a in:all 1 -", "a in all - 1");
        x("a in:all int ::", "a in all::int");
        x("a in:all 1 []", "a in all[1]");
        x(" a in:all 1 2 case", "case when a in all then 1 else 2 end");
        // a token that cannot continue the expression ends it, as after any complete operand,
        // which leaves it to the caller, as the alias of a column, say
        x("a in:all", "a in all 'b'");
        // ALL alone in brackets is the same list, and the IN goes out at the ')'
        x("a in:all", "a in (all)");
        x("a in:all", "a IN ( /* every value */ ALL )");
        x("a in:all not", "a not in (all)");
        x("a in:all b 1 = and", "a in (all) and b = 1");
        x("a in:all 1 -", "a in (all) - 1");
        x("a b in:all f", "f(a, b in (all))");
    }

    @Test
    public void testInAllInsideList() {
        // ALL is the whole list, so in the brackets of an IN it stands alone: it is no member of a
        // list and no operand
        assertFail("a in ('b', all)", 11, "ALL must be the whole list of IN, as in x IN ALL or x IN (ALL)");
        assertFail("a not in ('b', all)", 15, "ALL must be the whole list of IN, as in x IN ALL or x IN (ALL)");
        assertFail("a in (all, 'b')", 6, "ALL must be the whole list of IN, as in x IN ALL or x IN (ALL)");
        assertFail("a in (all + 1)", 6, "ALL must be the whole list of IN, as in x IN ALL or x IN (ALL)");
        assertFail("a in (all", 5, "unbalanced (");
        assertFail("a in ((all))", 7, "missing operator");
        // in brackets that are not the list of an IN, ALL is the operand it always was not
        assertFail("(all)", 1, "missing operator");
        assertFail("f(all)", 2, "missing operator");
        assertFail("a[all]", 2, "missing operator");
        assertFail("a within (all)", 10, "missing operator");
    }

    @Test
    public void testInAllInvalid() {
        // ALL stands for a list, not a value, so nothing can apply to it or follow it as an operand
        assertFail("in all", 0, "too few arguments for 'in' [found=0,expected=1]");
        assertFail("a in all all", 9, "missing operator");
        assertFail("a in all (1)", 9, "not a function call");
        assertFail("a in -all", 5, "unexpected operator");
        assertFail("a in (1 + all)", 8, "unexpected operator");
        assertFail("a between all and 1", 10, "missing operator");
        // ALL after a complete right operand of IN is no list of that IN, whatever completes the operand
        assertFail("a in f(b) all", 10, "missing operator");
        assertFail("a not in f(b) all", 14, "missing operator");
        assertFail("a in cast(b as int) all", 20, "missing operator");
        assertFail("a in case when b then 1 end all", 28, "missing operator");
        assertFail("a in b[1] all", 10, "missing operator");
        assertFail("a in array[1] all", 14, "missing operator");
        assertFail("f(a in g(b) all)", 12, "missing operator");
    }

    @Test
    public void testInOperator() throws Exception {
        x("a 10 = b x y in and", "a = 10 and b in (x,y)");
    }

    @Test
    public void testInvalidArraySyntaxInCast() throws Exception {
        assertQuery("select null::[]double;")
                .fails(13, "did you mean 'double[]'?");
        assertQuery("select null::[]float;")
                .fails(13, "did you mean 'float[]'?");
        assertQuery("select null::[];")
                .fails(13, "type definition is expected");
        assertQuery("select null::double []")
                .fails(20, "array type requires no whitespace: expected 'double[]' but found 'double  []'");
    }

    @Test
    public void testInvalidArraySyntaxInCreateTable() throws Exception {
        assertQuery("create table x(a []double)")
                .fails(17, "did you mean 'double[]'?");
        assertQuery("create table x(a []int)")
                .fails(17, "did you mean 'int[]'?");
        assertQuery("create table x(a [])")
                .fails(17, "column type is expected here");
        assertQuery("create table x(a [], b double)")
                .fails(17, "column type is expected here");
    }

    @Test
    public void testIsGeoHashBitsConstantNotValid() {
        Assert.assertFalse(ExpressionParser.isGeoHashBitsConstant("#00110")); // missing '#'
        Assert.assertFalse(ExpressionParser.isGeoHashBitsConstant("#0")); // missing '#'
    }

    @Test
    public void testIsGeoHashBitsConstantValid() {
        Assert.assertTrue(ExpressionParser.isGeoHashBitsConstant("##0"));
        Assert.assertTrue(ExpressionParser.isGeoHashBitsConstant("##1"));
        Assert.assertTrue(ExpressionParser.isGeoHashBitsConstant("##111111111100000000001111111111000000000011111111110000000000"));
    }

    @Test
    public void testIsGeoHashCharsConstantNotValid() {
        Assert.assertFalse(ExpressionParser.isGeoHashCharsConstant("##"));
    }

    @Test
    public void testIsGeoHashCharsConstantValid() {
        Assert.assertTrue(ExpressionParser.isGeoHashCharsConstant("#0"));
        Assert.assertTrue(ExpressionParser.isGeoHashCharsConstant("#1"));
        Assert.assertTrue(ExpressionParser.isGeoHashCharsConstant("#sp"));
        Assert.assertTrue(ExpressionParser.isGeoHashCharsConstant("#sp052w92p1p8"));
    }

    @Test
    public void testIsNotFalse() throws SqlException {
        x("a False !=", "a IS not False");
        x("tab.a False !=", "tab.a IS NOT False");
        x("'False' False !=", "'False' IS not False");
    }

    @Test
    public void testIsNotNull() throws SqlException {
        x("a NULL !=", "a IS NOT NULL");
        x("tab.a NULL !=", "tab.a IS NOT NULL");
        x("3 NULL !=", "3 IS NOT NULL");
        x("null NULL !=", "null IS NOT NULL");
        x("NULL NULL !=", "NULL IS NOT NULL");
        x("'null' NULL !=", "'null' IS NOT NULL");
        x("'' null || NULL !=", "('' || null) IS NOT NULL");
        assertFail("column is not 3", 7, "IS NOT must be followed by NULL, TRUE or FALSE");
        assertFail(". is not great", 2, "IS [NOT] not allowed here");
        assertFail("column is not $1", 7, "IS NOT must be followed by NULL, TRUE or FALSE");
        assertFail("column is not", 7, "IS NOT must be followed by NULL, TRUE or FALSE");
    }

    @Test
    public void testIsNotTrue() throws SqlException {
        x("a True !=", "a IS not True");
        x("tab.a True !=", "tab.a IS NOT True");
        x("'true' true !=", "'true' IS not true");
    }

    @Test
    public void testIsNull() throws SqlException {
        x("a NULL =", "a IS NULL");
        x("tab.a NULL =", "tab.a IS NULL");
        x("3 NULL =", "3 IS NULL");
        x("null NULL =", "null IS NULL");
        x("NULL NULL =", "NULL IS NULL");
        x("'null' NULL =", "'null' IS NULL");
        x("'' null | NULL =", "('' | null) IS NULL");
        assertFail("column is 3", 7, "IS must be followed by NULL, TRUE or FALSE");
        assertFail(". is great", 2, "IS [NOT] not allowed here");
        assertFail("column is $1", 7, "IS must be followed by NULL, TRUE or FALSE");
        assertFail("column is", 7, "IS must be followed by [NOT] NULL");
    }

    @Test
    public void testIsNullAfterTypedCastOrSubscript() throws Exception {
        // IS follows any completed operand, including a cast to a parameterised or array type
        // and a subscript
        x("x decimal_18_3 :: NULL =", "x::decimal(18,3) IS NULL");
        x("x decimal_18_3 :: NULL !=", "x::decimal(18,3) IS NOT NULL");
        x("x geohash6c :: NULL =", "x::geohash(6c) IS NULL");
        x("x 1 [] NULL !=", "x[1] IS NOT NULL");
        x("x double[] :: NULL !=", "x::double[] IS NOT NULL");
        assertFail("x::decimal(18,3) IS 1", 17, "IS must be followed by NULL, TRUE or FALSE");
        assertFail("x[1] IS NOT 1", 5, "IS NOT must be followed by NULL, TRUE or FALSE");
        assertQuery("""
                SELECT
                    x,
                    (CASE WHEN x > 1 THEN x END)::DECIMAL(18, 3) IS NULL a,
                    (CASE WHEN x > 1 THEN x END)::DECIMAL(18, 3) IS NOT NULL b,
                    (CASE WHEN x > 1 THEN 'sp052w92' END)::GEOHASH(6c) IS NULL c,
                    ARRAY[(CASE WHEN x > 1 THEN x END)::DOUBLE, 2.0][1] IS NULL d
                FROM long_sequence(2)
                """)
                .expectSize()
                .returns("""
                        x\ta\tb\tc\td
                        1\ttrue\tfalse\ttrue\ttrue
                        2\tfalse\ttrue\tfalse\tfalse
                        """);
    }

    @Test
    public void testIsTrue() throws SqlException {
        x("a True =", "a IS True");
        x("tab.a True =", "tab.a IS True");
        x("'true' true =", "'true' IS true");
        x("'' null | NULL =", "('' | null) IS NULL");
    }

    @Test
    public void testLambda() throws Exception {
        x("a blah blah in y and", "a in (`blah blah`) and y");
    }

    @Test
    public void testLambdaInOperator() throws SqlException {
        x("1  (select-choose a, b, c from (x)) +", "1 + (select a,b,c from x)");
    }

    @Test
    public void testLambdaInOperator2() throws SqlException {
        x("1  (select-choose a, b, c from (x)) +", "1 + select a,b,c from x");
    }

    @Test
    public void testLambdaInOperator3() throws SqlException {
        x(" (select-choose a, b, c from (x)) 1 +", "(select a,b,c from x) + 1");
    }

    @Test
    public void testLambdaMiddleParameter() throws SqlException {
        // With comma in tableAliasStop (for UNNEST syntax), the comma after
        // the FROM table terminates the lambda, and the remaining tokens are
        // consumed by the function call parser. Use the braced form
        // (testLambdaMiddleParameterBraced) for unambiguous behavior.
        x("1 2  (select-choose a, b, c, d from (z)) f", "f(1,2,select a,b,c,d from z, 4)");
    }

    @Test
    public void testLambdaMiddleParameterBraced() throws SqlException {
        x("1 2  (select-choose a, b, c, d from (z)) 4 f", "f(1,2,(select a,b,c,d from z), 4)");
    }

    @Test
    public void testListOfValues() throws SqlException {
        x("a.b", "a.b, c");
    }

    @Test
    public void testLiteralAndConstant() throws Exception {
        // expect that expression parser will stop after literal, because literal followed by constant does not
        // make sense
        x("x", "x \"a b\"");
    }

    @Test
    public void testLiteralDotSpaceLiteral() throws SqlException {
        x("a.", "a. b");
    }

    @Test
    public void testLiteralExit() throws Exception {
        x("a b x y b z c * +", "a + b * c(b(x,y),z) lit");
    }

    @Test
    public void testLiteralSpaceDot() throws SqlException {
        x("a", "a .b");
    }

    @Test
    public void testLiteralSpaceDotQuoted() throws SqlException {
        x("a", "a .\"b\"");
    }

    @Test
    public void testMissingArgAtBraceError() {
        assertFail("x * 4 + c(x,y,)", 14, "missing arguments");
    }

    @Test
    public void testMissingArgError() {
        assertFail("x * 4 + c(x,,y)", 12, "missing arguments");
    }

    @Test
    public void testMissingArgError2() {
        assertFail("x * 4 + c(,x,y)", 10, "missing arguments");
    }

    @Test
    public void testNestedFunctions() throws Exception {
        x("4 8 y f r z", "z(4, r(f(8,y)))");
    }

    @Test
    public void testNestedOperator() throws Exception {
        x("a c 4 * d b +", "a + b( c * 4, d)");
    }

    @Test
    public void testNewLambda() throws SqlException {
        x("x  (select-choose a from (tab)) in", "x in (select a from tab)");
    }

    @Test
    public void testNewLambdaMultipleExpressions() throws SqlException {
        x("x  (select-choose a from (tab)) in y  (select-choose * from (X)) in and k 10 > and", "x in (select a from tab) and y in (select * from X) and k > 10");
    }

    @Test
    public void testNewLambdaNested() throws SqlException {
        x("x  (select-choose a, b from (T where c in (select-choose * from (Y)) and a = b)) in", "x in (select a,b from T where c in (select * from Y) and a=b)");
    }

    @Test
    public void testNewLambdaQuerySyntax() throws SqlException {
        x("x  (select-choose a, b from (T)) in", "x in (select a,b, from T)");
    }

    @Test
    public void testNewLambdaUnbalancedBrace() {
        assertFail("x in (select a,b from T", 5, "unbalanced (");
    }

    @Test
    public void testNoArgFunction() throws Exception {
        x("a b 4 * +", "a+b()*4");
    }

    @Test
    public void testNoFunctionNameForListOfArgs() {
        assertFail(
                "cast((10,20) as short)",
                11,
                "no function or operator?"
        );
    }

    @Test
    public void testNotIn() throws Exception {
        x("x 'a' 'b' in not", "x not in ('a','b')");
    }

    @Test
    public void testNotInReverseContext() throws Exception {
        x("a x 'a' 'b' in not and", "a and not x in ('a','b')");
    }

    @Test
    public void testNotInTimestamp() throws Exception {
        x("x '2022-01-01' in not", "x not in '2022-01-01'");
    }

    @Test
    public void testNotOperator() throws SqlException {
        x("aboolean true = aboolean false not = not or", "aboolean = true or not aboolean = not false");
    }

    @Test
    public void testOverlappedBraceBracket() {
        assertFail(
                "a([i)]",
                2,
                "'[' is unexpected here"
        );
    }

    @Test
    public void testOverlappedBracketBrace() {
        assertFail(
                "a[f(i])",
                3,
                "unbalanced ("
        );
    }

    @Test
    public void testPGOperator() throws SqlException {
        x("c.relname E'^(movies\\\\.csv)$' ~", "c.relname ~ E'^(movies\\\\.csv)$'");
    }

    @Test
    public void testSimple() throws Exception {
        x("a b x y c * 2 / +", "a + b * c(x,y)/2");
    }

    @Test
    public void testSimpleArrayDereference() throws SqlException {
        x("a i []", "a[i]");
    }

    @Test
    public void testSimpleCase() throws SqlException {
        x(" w1 th1 w2 th2 els case", "case when w1 then th1 when w2 then th2 else els end");
    }

    @Test
    public void testSimpleLiteralExit() throws Exception {
        x("a", "a lit");
    }

    @Test
    public void testStackOverflowLeavesNoStateForNextStatement() throws Exception {
        assertMemoryLeak(() -> {
            // Every level nests a sub-query inside an EXTRACT call, so the overflow unwinds through
            // levels that each left an open 'extract(' on the operator stack. The FROM check of the
            // next statement scans that stack and would read the stale tokens.
            final int depth = 10_000;
            final StringSink sql = new StringSink();
            sql.put("SELECT ");
            for (int i = 0; i < depth; i++) {
                sql.put("extract(year FROM (SELECT ");
            }
            sql.put("now()");
            for (int i = 0; i < depth; i++) {
                sql.put("))");
            }
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // The compile runs on a thread with a small stack of its own, so the nested
                // sub-queries exhaust it whatever stack size the JVM gives the test thread. The
                // statements after it run on the test thread, on the same compiler.
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final Thread thread = new Thread(
                        null,
                        () -> {
                            try {
                                compiler.compile(sql, sqlExecutionContext);
                            } catch (Throwable th) {
                                failure.set(th);
                            }
                        },
                        "overflow",
                        256 * 1024
                );
                thread.start();
                thread.join();
                if (!(failure.get() instanceof StackOverflowError)) {
                    throw new AssertionError("expected StackOverflowError", failure.get());
                }
                assertQuery("SELECT x FROM long_sequence(3)")
                        .withCompiler(compiler)
                        .expectSize()
                        .returns("""
                                x
                                1
                                2
                                3
                                """);
                assertQuery("SELECT x FROM long_sequence(3) WHERE x > (SELECT min(x) FROM long_sequence(3))")
                        .withCompiler(compiler)
                        .returns("""
                                x
                                2
                                3
                                """);
            }
        });
    }

    @Test
    public void testStringAggDistinctRewrites() throws SqlException {
        x("foo ',' string_distinct_agg", "string_distinct_agg(foo, ',')");
        x("foo ',' string_distinct_agg", "string_agg(distinct foo, ',')");

        x("1 1 + ',' string_distinct_agg", "string_distinct_agg(1+1, ',')");
        x("1 1 + ',' string_distinct_agg", "string_agg(distinct 1+1, ',')");

        x("bar foo ',' string_distinct_agg", "string_distinct_agg(foo(bar), ',')");
        x("bar foo ',' string_distinct_agg", "string_agg(distinct foo(bar), ',')");

        x("bar foo ',' string_distinct_agg varchar cast", "cast (string_distinct_agg(foo(bar), ',') as varchar)");
        x("bar foo ',' string_distinct_agg varchar cast", "cast (string_agg(distinct foo(bar), ',') as varchar)");

        // check 'distinct' as a column name works when quoted
        x("distinct ',' string_agg varchar cast", "cast (string_agg(\"distinct\", ',') as varchar)");
        // not re-written when string_agg is not a function
        x("string_agg distinct foo", "foo(string_agg, distinct)");
        x("distinctnot string_agg", "string_agg(distinctnot)");
        x("bar string_agg distinct foo", "foo(bar, string_agg, distinct)");
        x("string_agg bar distinct foo", "foo(bar(string_agg), distinct)");

        assertFail("string_agg(distinct)", 11, "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"distinct\"");
        assertFail("notcount(distinct foo, ',')", 18, "dangling literal");
        assertFail("notcount(distinct foo)", 18, "dangling literal");
    }

    @Test
    public void testStringAggDistinct_orderByNotSupported() {
        assertFail("string_agg(distinct foo, ',' order by bar)", 29, "ORDER BY not supported for string_distinct_agg");
    }

    @Test
    public void testStringConcat() throws SqlException {
        x("a 'b' || c || d ||", "a||'b'||c||d");
    }

    @Test
    public void testTextArrayQualifier() throws SqlException {
        x("'{hello}' text[] ::", "'{hello}'::text[]");
    }

    @Test
    public void testTimestampWithTimezone() throws SqlException {
        x("'2021-12-31 15:15:51.663+00:00' timestamp cast",
                "cast('2021-12-31 15:15:51.663+00:00' as timestamp with time zone)");
    }

    @Test
    public void testTooManyDots() {
        assertFail("a..b",
                2,
                "too many dots"
        );
    }

    @Test
    public void testTypeQualifier() throws SqlException {
        x("'hello' something ::", "'hello'::something");
    }

    @Test
    public void testUnary() throws Exception {
        x("4 c - *", "4 * -c");
    }

    @Test
    public void testUnaryComplement() throws Exception {
        x("1 ~ 1 >", "~1 > 1");
        x("1 ~ - ~ - 1 - ~ >", "-~-~1 > ~-1");
    }

    @Test
    public void testUnbalancedLeftBrace() {
        assertFail("a+b(5,c(x,y)", 3, "unbalanced");
    }

    @Test
    public void testUnbalancedRightBraceExit() throws Exception {
        x("a 5 x y c b +", "a+b(5,c(x,y)))");
    }

    @Test
    public void testUnquotedRegexFail() {
        assertFail(
                "s ~ '.*TDF",
                4,
                "unclosed quoted string?"
        );
    }

    @Test
    public void testUnquotedStrFail() {
        assertFail(
                "s ~ 'TDF",
                4,
                "unclosed quoted string?"
        );
    }

    @Test
    public void testUnquotedStrFail2() {
        assertFail(
                "s ~ 'TDF''",
                4,
                "unclosed quoted string?"
        );
    }

    @Test
    public void testUnquotedStrFail3() {
        assertFail(
                "s ~ 'TDF''A''",
                4,
                "unclosed quoted string?"
        );
    }

    @Test
    public void testValueListAcceptedInListPositions() throws SqlException {
        x("a b c in", "a in (b, c)");
        x("1 2 f", "f(1, 2)");
        x("a b c in not", "a not in (b, c)");
    }

    @Test
    public void testValueListRejectedInScalarPositions() {
        assertFail("1 + (2, 3)", 4, "value list is not allowed here");
        assertFail("1 = (2, 3)", 4, "value list is not allowed here");
        assertFail("case when (true, false) then 1 end", 10, "value list is not allowed here");
        assertFail("1 + case when true then 1 else (2, 3) end", 31, "value list is not allowed here");
        assertFail("v in (1, case when true then 1 else (2, 3) end)", 36, "value list is not allowed here");
        assertFail("(2, 3) + 1", 0, "value list is not allowed here");
        assertFail("a[(1, 2)]", 2, "value list is not allowed here");
        assertFail("(2, 3)", 0, "value list is not allowed here");
    }

    @Test
    public void testValueListRejectedInScalarStatements() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE k (v LONG)");
            execute("INSERT INTO k VALUES (1), (2), (3)");
            assertQuery("SELECT 1 + (2, 3)").noLeakCheck().fails(11, "value list is not allowed here");
            assertQuery("SELECT 1 = (2, 3)").noLeakCheck().fails(11, "value list is not allowed here");
            assertQuery("SELECT CASE WHEN (true, false) THEN 1 END").noLeakCheck().fails(17, "value list is not allowed here");
            assertQuery("SELECT CASE WHEN (true, false) THEN 1 ELSE 0 END").noLeakCheck().fails(17, "value list is not allowed here");
            assertQuery("SELECT 1 + CASE WHEN true THEN 1 ELSE (2, 3) END").noLeakCheck().fails(38, "value list is not allowed here");
            assertQuery("SELECT v FROM k WHERE v IN (1, CASE WHEN true THEN 1 ELSE (2, 3) END)").noLeakCheck().fails(58, "value list is not allowed here");
            assertQuery("SELECT 5 - (SELECT 1 = (2, 3))").noLeakCheck().fails(23, "value list is not allowed here");
            assertQuery("SELECT (2, 3)").noLeakCheck().fails(7, "value list is not allowed here");
            assertQuery("SELECT v, (v, 3) FROM k").noLeakCheck().fails(10, "value list is not allowed here");
            assertQuery("SELECT v FROM k WHERE (v, 3)").noLeakCheck().fails(22, "value list is not allowed here");
            assertQuery("SELECT v FROM k WHERE v IN (1, 3)").noLeakCheck().returns("v\n1\n3\n");
            execute("CREATE TABLE j (v LONG, w LONG)");
            execute("INSERT INTO j VALUES (1, 10), (2, 20)");
            assertQuery("SELECT j.v, j2.w FROM j JOIN j j2 ON (v, w)").noLeakCheck().noRandomAccess().returns("v\tw\n1\t10\n2\t20\n");
        });
    }

    @Test
    public void testWhacky() {
        assertFail("a-^b", 1, "too few arguments for '-' [found=1,expected=2]");
    }

    @Test
    public void testWindowFrameCurrentRowWithPrecedingEnd() {
        // Frame starting from CURRENT ROW cannot have PRECEDING end
        assertFail(
                "f(c) over (partition by b order by ts rows between current row and 2 preceding)",
                69,
                "frame starting from CURRENT ROW must end with CURRENT ROW or FOLLOWING"
        );
    }

    @Test
    public void testWindowFrameExcludeGroup() throws SqlException {
        x("c avg over (partition by b order by ts rows between unbounded preceding and current row exclude group)",
                "avg(c) over (partition by b order by ts rows between UNBOUNDED PRECEDING and current row EXCLUDE GROUP)");
    }

    @Test
    public void testWindowFrameExcludeTies() throws SqlException {
        x("c avg over (partition by b order by ts rows between unbounded preceding and current row exclude ties)",
                "avg(c) over (partition by b order by ts rows between UNBOUNDED PRECEDING and current row EXCLUDE TIES)");
    }

    @Test
    public void testWindowFrameExpressionWithExcludeTies() throws SqlException {
        // Expression in frame bound with EXCLUDE TIES
        x("c f over (partition by b order by ts rows between 1 1 / preceding and unbounded following exclude ties)",
                "f(c) over (partition by b order by ts rows between 1/1 preceding and unbounded following exclude ties)");
    }

    @Test
    public void testWindowFrameFollowingWithPrecedingEnd() {
        // Frame starting from FOLLOWING cannot have PRECEDING end
        assertFail(
                "f(c) over (partition by b order by ts rows between 1 following and 2 preceding)",
                69,
                "frame starting from FOLLOWING must end with FOLLOWING"
        );
    }

    @Test
    public void testWindowFrameMissingLowerBoundValue() {
        // Missing value before PRECEDING in lower bound
        assertFail(
                "avg(a) over(partition by b order by ts rows between preceding and current row)",
                52,
                "frame bound value expected before 'preceding'"
        );
    }

    @Test
    public void testWindowFrameMissingUpperBoundValue() {
        // Missing value before PRECEDING in upper bound
        assertFail(
                "avg(a) over(partition by b order by ts rows between 10 preceding and preceding)",
                69,
                "frame bound value expected before 'preceding'"
        );
    }

    @Test
    public void testWindowFrameSingleBoundFollowing() {
        // Single-bound mode only allows PRECEDING, not FOLLOWING
        assertFail(
                "f(c) over (partition by b order by ts rows 12 following)",
                46,
                "single-bound frame specification requires PRECEDING, use BETWEEN for FOLLOWING"
        );
    }

    @Test
    public void testWindowFrameTimeUnitWithGroups() {
        // Time units are only valid with RANGE, not GROUPS
        assertFail(
                "f(c) over (partition by b order by a groups 10 day preceding)",
                47,
                "time units are only valid with RANGE frames, not ROWS or GROUPS"
        );
    }

    @Test
    public void testWindowFrameTimeUnitWithRows() {
        // Time units are only valid with RANGE, not ROWS
        assertFail(
                "f(c) over (partition by b order by a rows 10 day preceding)",
                45,
                "time units are only valid with RANGE frames, not ROWS or GROUPS"
        );
    }

    @Test
    public void testWindowFrameUnboundedFollowingAsStart() {
        // UNBOUNDED FOLLOWING cannot be frame start
        assertFail(
                "avg(a) over(partition by b order by ts rows between unbounded following and current row)",
                62,
                "frame start cannot be UNBOUNDED FOLLOWING, use UNBOUNDED PRECEDING"
        );
    }

    @Test
    public void testWindowFrameUnboundedPrecedingAsEnd() {
        // UNBOUNDED PRECEDING cannot be frame end
        assertFail(
                "avg(a) over(partition by b order by ts rows between current row and unbounded preceding)",
                78,
                "frame end cannot be UNBOUNDED PRECEDING, use UNBOUNDED FOLLOWING"
        );
    }

    @Test
    public void testWindowFunctionArithmetic() throws SqlException {
        // RPN: left operand, right operand, operator
        x("row_number over () 1 +", "row_number() over () + 1");
    }

    @Test
    public void testWindowFunctionArithmeticWithOrderBy() throws SqlException {
        // Window function with ORDER BY plus arithmetic
        x("row_number over (order by ts) 1 +", "row_number() OVER (ORDER BY ts) + 1");
    }

    @Test
    public void testWindowFunctionAsArgumentToWindowFunction() throws SqlException {
        // Window function as argument to another window function
        // sum(row_number() OVER ()) OVER ()
        // Expected RPN: the inner window function is parsed first, then becomes argument to outer
        x("row_number over () sum over ()",
                "sum(row_number() OVER ()) OVER ()");
    }

    @Test
    public void testWindowFunctionCumulative() throws SqlException {
        // CUMULATIVE is shorthand for ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        x("x sum over (order by ts rows between unbounded preceding and current row)",
                "sum(x) over (order by ts cumulative)");
    }

    @Test
    public void testWindowFunctionCumulativeCaseInsensitive() throws SqlException {
        // CUMULATIVE is case-insensitive
        x("x sum over (order by ts rows between unbounded preceding and current row)",
                "sum(x) over (order by ts CUMULATIVE)");
    }

    @Test
    public void testWindowFunctionCumulativeVwap() throws SqlException {
        // VWAP: cumulative sum of (price * volume) / cumulative sum of volume, partitioned by symbol
        // ORDER BY timestamp is explicit but will be ignored by optimizer for time-series tables
        x("price volume * sum over (partition by symbol order by timestamp rows between unbounded preceding and current row) " +
                        "volume sum over (partition by symbol order by timestamp rows between unbounded preceding and current row) /",
                "sum(price * volume) over (partition by symbol order by timestamp cumulative) / " +
                        "sum(volume) over (partition by symbol order by timestamp cumulative)");
    }

    @Test
    public void testWindowFunctionCumulativeWithPartitionBy() throws SqlException {
        // CUMULATIVE with PARTITION BY
        x("x sum over (partition by symbol order by ts rows between unbounded preceding and current row)",
                "sum(x) over (partition by symbol order by ts cumulative)");
    }

    @Test
    public void testWindowFunctionCumulativeWithoutOrderBy() {
        // CUMULATIVE requires ORDER BY - error points to CUMULATIVE keyword
        assertFail(
                "sum(x) over (partition by y cumulative)",
                28,
                "CUMULATIVE requires an ORDER BY clause"
        );
    }

    @Test
    public void testWindowFunctionCumulativeWithoutOrderByNoPartition() {
        // CUMULATIVE requires ORDER BY even without PARTITION BY
        assertFail(
                "sum(x) over (cumulative)",
                13,
                "CUMULATIVE requires an ORDER BY clause"
        );
    }

    @Test
    public void testWindowFunctionDivision() throws SqlException {
        // Two window functions divided by each other
        x("x sum over (partition by y) x count over (partition by y) /",
                "sum(x) over (partition by y) / count(x) over (partition by y)");
    }

    @Test
    public void testWindowFunctionDivisionWithCastInPartitionBy() throws SqlException {
        // VWAP-style: two window functions with :: cast in partition by
        // RPN for ts::date is "ts date ::" (operand, type, cast operator)
        x("price volume * sum over (partition by symbol, ts date :: order by ts) volume sum over (partition by symbol, ts date :: order by ts) /",
                "sum(price * volume) over (partition by symbol, ts::date order by ts) / sum(volume) over (partition by symbol, ts::date order by ts)");
    }

    @Test
    public void testWindowFunctionFrameBoundAbruptEnd() {
        assertFail(
                "sum(x) over (order by ts rows between",
                30,
                "'unbounded', 'current' or expression expected"
        );
    }

    @Test
    public void testWindowFunctionFrameBoundExprAbruptEnd() {
        assertFail(
                "sum(x) over (order by ts rows",
                25,
                "'between', 'unbounded', 'current' or expression expected"
        );
    }

    // Tests for window function argument ordering
    // For regular functions: f(a, b, c) -> RPN: "a b c f"
    // Window functions should follow the same pattern

    @Test
    public void testWindowFunctionFrameBoundInvalidOperator() {
        assertFail(
                "sum(x) over (order by ts rows between + preceding and current row)",
                38,
                "too few arguments for '+'"
        );
    }

    @Test
    public void testWindowFunctionIgnoreNullTypo() {
        // Common typo: "null" instead of "nulls"
        assertFail(
                "lag(d, 1) ignore null over () from tab",
                17,
                "'nulls' expected, not 'null'"
        );
    }

    @Test
    public void testWindowFunctionIgnoreNulls() throws SqlException {
        x("i first_value ignore nulls over (order by ts)", "first_value(i) ignore nulls over (order by ts)");
    }

    @Test
    public void testWindowFunctionIgnoreNullsWithExclude() throws SqlException {
        x("j first_value ignore nulls over (partition by i order by ts rows between 2 preceding and 1 preceding exclude current row)",
                "first_value(j) ignore nulls over (partition by i order by ts rows between 2 preceding and 1 preceding exclude current row)");
    }

    @Test
    public void testWindowFunctionIgnoreNullsWithoutOver() {
        // IGNORE NULLS requires OVER clause
        assertFail(
                "lag(1.0) ignore nulls from trades",
                22,
                "'over' expected after 'nulls'"
        );
    }

    @Test
    public void testWindowFunctionIgnoreWithoutNulls() {
        // IGNORE must be followed by NULLS
        assertFail(
                "lag(d, 1) ignore over () from tab",
                17,
                "'nulls' expected after 'ignore'"
        );
    }

    @Test
    public void testWindowFunctionInBothThenAndElse() throws SqlException {
        // Window function in both THEN and ELSE (arguments appear before function names in RPN)
        x(" x 0 > x sum over (partition by a) x avg over (order by ts) case",
                "case when x > 0 then sum(x) over (partition by a) else avg(x) over (order by ts) end");
    }

    @Test
    public void testWindowFunctionInCaseDifferentOverSpecs() throws SqlException {
        // Window functions with different OVER specs in THEN vs ELSE
        x(" x 0 > x sum over (partition by a order by ts) x sum over (order by ts) case",
                "CASE WHEN x > 0 THEN sum(x) OVER (PARTITION BY a ORDER BY ts) ELSE sum(x) OVER (ORDER BY ts) END");
    }

    @Test
    public void testWindowFunctionInCaseExpression() throws SqlException {
        // Window function inside CASE WHEN expression - two occurrences
        // Both window functions should be parsed with their OVER clauses
        x(" row_number over (order by ts) 1 = 'first' row_number over (order by ts) 3 = 'last' 'middle' case",
                "CASE WHEN row_number() OVER (ORDER BY ts) = 1 THEN 'first' WHEN row_number() OVER (ORDER BY ts) = 3 THEN 'last' ELSE 'middle' END");
    }

    @Test
    public void testWindowFunctionInCaseThenClause() throws SqlException {
        // Window function in THEN clause (x argument appears before sum in RPN)
        x(" x 0 > x sum over (partition by y) 0 case", "case when x > 0 then sum(x) over (partition by y) else 0 end");
    }

    @Test
    public void testWindowFunctionInCaseWhenCondition() throws SqlException {
        // Window function in WHEN condition (comparing with a value)
        x(" row_number over (partition by x) 5 > 1 0 case", "case when row_number() over (partition by x) > 5 then 1 else 0 end");
    }

    @Test
    public void testWindowFunctionInCaseWithCast() throws SqlException {
        // Window function with cast inside CASE
        x(" x 0 > row_number over (order by ts) string :: 'N/A' case",
                "CASE WHEN x > 0 THEN row_number() OVER (ORDER BY ts)::string ELSE 'N/A' END");
    }

    @Test
    public void testWindowFunctionInMultipleCaseBranches() throws SqlException {
        // Window functions in multiple CASE branches (arguments appear before function names in RPN)
        x(" a 1 = x sum over (order by ts) a 2 = x avg over (partition by b) 0 case",
                "case when a = 1 then sum(x) over (order by ts) when a = 2 then avg(x) over (partition by b) else 0 end");
    }

    @Test
    public void testWindowFunctionInSimpleCase() throws SqlException {
        // Simple CASE expression with window function
        x("x 1 row_number over (partition by y) 0 case",
                "case x when 1 then row_number() over (partition by y) else 0 end");
    }

    @Test
    public void testWindowFunctionInWindowFrameBound() throws SqlException {
        x(
                "x sum over (order by ts rows between "
                        + "y row_number over (partition by z order by ts) + preceding and current row)",
                "sum(x) over (order by ts rows between "
                        + "y + row_number() over (partition by z order by ts) preceding and current row)"
        );
    }

    @Test
    public void testWindowFunctionInWindowOrderBy() throws SqlException {
        x(
                "x sum over (order by y z row_number over (partition by a order by b) * + desc)",
                "sum(x) over (order by y + z * row_number() over (partition by a order by b) desc)"
        );
    }

    @Test
    public void testWindowFunctionInWindowPartitionBy() throws SqlException {
        x(
                "x sum over (partition by a, b row_number over (partition by c order by d) +, e order by f)",
                "sum(x) over (partition by a, b + row_number() over (partition by c order by d), e order by f)"
        );
    }

    @Test
    public void testWindowFunctionInWindowPartitionByManyLevels() throws SqlException {
        final int levels = 16;
        x(
                "x sum over (partition by ".repeat(levels) + 'a' + ")".repeat(levels),
                "sum(x) over (partition by ".repeat(levels) + 'a' + ")".repeat(levels)
        );
    }

    @Test
    public void testWindowFunctionInWindowPartitionByThreeLevels() throws SqlException {
        x(
                "x sum over (partition by a "
                        + "y sum over (partition by b row_number over (partition by c order by d) +) +)",
                "sum(x) over (partition by a "
                        + "+ sum(y) over (partition by b + row_number() over (partition by c order by d)))"
        );
    }

    @Test
    public void testWindowFunctionInWindowSpecErrorsLeaveParserReusable() throws SqlException {
        final String[][] failures = {
                {"sum(x) over (partition by a + row_number() over (order by ), b)", "58", "Expression expected"},
                {
                        "sum(x) over (partition by a + row_number() over (partition by b",
                        "62",
                        "'order', ',' or ')' expected"
                },
                {"sum(x) over (partition by a + (row_number() over (partition by b order by c)", "30", "unbalanced ("}
        };
        for (String[] failure : failures) {
            assertFail(failure[0], Integer.parseInt(failure[1]), failure[2]);
            x(
                    "x sum over (partition by a row_number over (partition by b order by c) +, d)",
                    "sum(x) over (partition by a + row_number() over (partition by b order by c), d)"
            );
        }
    }

    @Test
    public void testWindowFunctionInsideCase() throws SqlException {
        // Note: leading space is due to how CASE expressions are serialized in RPN
        x(" x 0 > 1 row_number over (partition by x) case", "case when x > 0 then 1 else row_number() over (partition by x) end");
    }

    @Test
    public void testWindowFunctionInvalidFrameKeyword() {
        // Invalid frame keyword should give a helpful error message listing valid options
        assertFail(
                "sum(x) over (order by ts invalid_keyword)",
                25,
                "'rows', 'range', 'groups', 'cumulative' or ')' expected"
        );
    }

    @Test
    public void testWindowFunctionLeadThreeArgs() throws SqlException {
        // lead(x, 2, -1) should produce RPN: "x 2 -1 lead over (...)"
        x("x 2 1 - lead over (order by ts)", "lead(x, 2, -1) over (order by ts)");
    }

    @Test
    public void testWindowFunctionMultipleArithmetic() throws SqlException {
        // Multiple window functions in arithmetic expression
        x("x sum over (order by ts) x lag over (order by ts) - x avg over (order by ts) /",
                "(sum(x) over (order by ts) - lag(x) over (order by ts)) / avg(x) over (order by ts)");
    }

    @Test
    public void testWindowFunctionNestedParenthesesWithCast() throws SqlException {
        // Deeply nested parentheses with cast
        x("row_number over (order by ts) int ::", "(((row_number() OVER (ORDER BY ts))))::int");
    }

    @Test
    public void testWindowFunctionNthValueTwoArgs() throws SqlException {
        // nth_value(x, 2) should produce RPN: "x 2 nth_value over (...)"
        x("x 2 nth_value over (order by ts)", "nth_value(x, 2) over (order by ts)");
    }

    @Test
    public void testWindowFunctionOrderByAbruptEnd() {
        // ORDER BY has explicit null check
        assertFail(
                "sum(x) over (order by",
                19,
                "Expression expected"
        );
    }

    @Test
    public void testWindowFunctionOrderByEmptyList() {
        // Empty ORDER BY list should fail - "order by" followed immediately by ')'
        assertFail(
                "sum(x) over (order by )",
                22,
                "Expression expected"
        );
    }

    @Test
    public void testWindowFunctionOrderByFourArgFunction() throws SqlException {
        // ORDER BY with a 4-argument function
        x("x sum over (order by d c b a func)", "sum(x) over (order by func(a, b, c, d))");
    }

    @Test
    public void testWindowFunctionOrderByMultipleThreeArgFunctions() throws SqlException {
        // ORDER BY with multiple 3-argument functions
        x("x sum over (order by c b a f1, f e d f2 desc)",
                "sum(x) over (order by f1(a, b, c), f2(d, e, f) desc)");
    }

    @Test
    public void testWindowFunctionOrderByNestedThreeArgFunction() throws SqlException {
        // ORDER BY with nested function calls
        x("x sum over (order by a b inner c outer)",
                "sum(x) over (order by outer(inner(a, b), c))");
    }

    @Test
    public void testWindowFunctionOrderByOnlyComma() {
        // Just a comma after ORDER BY should fail
        assertFail(
                "sum(x) over (order by ,)",
                22,
                "Expression expected"
        );
    }

    @Test
    public void testWindowFunctionOrderByThreeArgFunction() throws SqlException {
        // ORDER BY with a 3-argument function - args should be in correct order
        x("x sum over (order by c b a func)", "sum(x) over (order by func(a, b, c))");
    }

    @Test
    public void testWindowFunctionOrderByThreeArgFunctionDesc() throws SqlException {
        // ORDER BY with a 3-argument function and DESC
        x("x sum over (order by c b a func desc)", "sum(x) over (order by func(a, b, c) desc)");
    }

    @Test
    public void testWindowFunctionOrderByThreeArgFunctionWithExpressions() throws SqlException {
        // ORDER BY with 3-arg function containing expressions
        x("x sum over (order by c 3 - b 2 * a 1 + func)",
                "sum(x) over (order by func(a + 1, b * 2, c - 3))");
    }

    @Test
    public void testWindowFunctionOrderByTrailingComma() {
        // Trailing comma in ORDER BY should fail - "order by a," followed by ')'
        assertFail(
                "sum(x) over (order by a,)",
                24,
                "Expression expected"
        );
    }

    @Test
    public void testWindowFunctionOrderByTrailingCommaBeforeRows() {
        // Trailing comma in ORDER BY should fail - "order by a," followed by ROWS
        // Note: "rows" gets parsed as an identifier/expression, then fails on "between"
        assertFail(
                "sum(x) over (order by a, rows between unbounded preceding and current row)",
                30,
                "too few arguments for 'between'"
        );
    }

    // Tests to prove PARTITION BY parsing bug - empty lists and trailing commas should be rejected
    // See https://github.com/questdb/questdb/pull/6626

    @Test
    public void testWindowFunctionOrderByTwoArgFunction() throws SqlException {
        // ORDER BY with a 2-argument function
        x("x sum over (order by a b func)", "sum(x) over (order by func(a, b))");
    }

    @Test
    public void testWindowFunctionPartitionByAbruptEnd() {
        assertFail(
                "sum(x) over (partition by",
                23,
                "column name expected"
        );
    }

    @Test
    public void testWindowFunctionPartitionByEmptyList() {
        // Empty PARTITION BY list should fail - "partition by" followed immediately by ORDER
        assertFail(
                "sum(x) over (partition by order by ts)",
                26,
                "column name expected"
        );
    }

    @Test
    public void testWindowFunctionPartitionByEmptyListWithCloseParen() {
        // Empty PARTITION BY list should fail - "partition by" followed immediately by ')'
        assertFail(
                "sum(x) over (partition by )",
                26,
                "column name expected"
        );
    }

    @Test
    public void testWindowFunctionPartitionByExpression() throws SqlException {
        x("i avg over (partition by sym '%aaa%' like order by ts)", "avg(i) over (partition by sym like '%aaa%' order by ts)");
    }

    @Test
    public void testWindowFunctionPartitionByFourArgFunction() throws SqlException {
        // PARTITION BY with a 4-argument function
        x("x sum over (partition by d c b a func)", "sum(x) over (partition by func(a, b, c, d))");
    }

    // Tests to check if ORDER BY has the same bug as PARTITION BY
    // (empty lists and trailing commas)

    @Test
    public void testWindowFunctionPartitionByFunctionCall() throws SqlException {
        x("row_number over (partition by 'y' ts timestamp_floor order by temp desc)",
                "row_number() over (partition by timestamp_floor('y', ts) order by temp desc)");
    }

    @Test
    public void testWindowFunctionPartitionByInvalidOperator() {
        assertFail(
                "sum(x) over (partition by +)",
                26,
                "too few arguments for '+'"
        );
    }

    @Test
    public void testWindowFunctionPartitionByInvalidOperator2() {
        assertFail(
                "sum(x) over (partition by *)",
                26,
                "too few arguments for '*'"
        );
    }

    @Test
    public void testWindowFunctionPartitionByKeywordAsExpr() {
        assertFail(
                "sum(x) over (partition by from)",
                26,
                "table and column names that are SQL keywords have to be enclosed in double quotes"
        );
    }

    // Tests for ORDER BY with multi-argument function expressions

    @Test
    public void testWindowFunctionPartitionByMultipleTrailingCommas() {
        // Multiple trailing commas should fail
        assertFail(
                "sum(x) over (partition by a,,)",
                29,
                "column name expected"
        );
    }

    @Test
    public void testWindowFunctionPartitionByOnlyComma() {
        // Just a comma after PARTITION BY should fail
        assertFail(
                "sum(x) over (partition by ,)",
                27,
                "column name expected"
        );
    }

    @Test
    public void testWindowFunctionPartitionBySelectAsExpr() {
        assertFail(
                "sum(x) over (partition by select)",
                33,
                "[distinct] column expected"
        );
    }

    @Test
    public void testWindowFunctionPartitionByThreeArgFunction() throws SqlException {
        // PARTITION BY with a 3-argument function - args should be in correct order
        x("x sum over (partition by c b a func)", "sum(x) over (partition by func(a, b, c))");
    }

    @Test
    public void testWindowFunctionPartitionByTrailingComma() {
        // Trailing comma in PARTITION BY should fail - "partition by a," followed by ')'
        assertFail(
                "sum(x) over (partition by a,)",
                28,
                "column name expected"
        );
    }

    @Test
    public void testWindowFunctionPartitionByTrailingCommaBeforeOrder() {
        // Trailing comma in PARTITION BY should fail - "partition by a," followed by ORDER
        assertFail(
                "sum(x) over (partition by a, order by ts)",
                29,
                "column name expected"
        );
    }

    @Test
    public void testWindowFunctionRangeFrameWithTimeUnit() throws SqlException {
        x("ts max over (order by ts range between '12' hour preceding and current row)",
                "max(ts) over (order by ts range between '12' hour preceding and current row)");
    }

    // Tests for PARTITION BY with multi-argument function expressions

    @Test
    public void testWindowFunctionRespectWithoutNulls() {
        // RESPECT must be followed by NULLS
        assertFail(
                "lag(d, 1) respect over () from tab",
                18,
                "'nulls' expected after 'respect'"
        );
    }

    @Test
    public void testWindowFunctionRowsFrame() throws SqlException {
        x("ts max over (order by ts rows between unbounded preceding and current row)",
                "max(ts) over (order by ts rows between unbounded preceding and current row)");
    }

    @Test
    public void testWindowFunctionRowsFrameExcludeCurrentRow() throws SqlException {
        x("j avg over (partition by i order by ts rows between 2 preceding and 1 preceding exclude current row)",
                "avg(j) over (partition by i order by ts rows between 2 preceding and 1 preceding exclude current row)");
    }

    // Tests to verify parseWindowExpr error handling
    // All these produce proper SqlException errors (no NPEs)

    // Window function tests
    @Test
    public void testWindowFunctionSimple() throws SqlException {
        x("row_number over ()", "row_number() over ()");
    }

    @Test
    public void testWindowFunctionThreeArgs() throws SqlException {
        // lag(x, 1, 0) should produce RPN: "x 1 0 lag over (...)"
        // This tests if 3+ argument window functions have correct arg order
        x("x 1 0 lag over (order by ts)", "lag(x, 1, 0) over (order by ts)");
    }

    @Test
    public void testWindowFunctionThreeArgsWithExpressions() throws SqlException {
        // lag(a + b, 1, c * 2) - more complex expressions as arguments
        x("a b + 1 c 2 * lag over (order by ts)", "lag(a + b, 1, c * 2) over (order by ts)");
    }

    @Test
    public void testWindowFunctionTwoArgs() throws SqlException {
        // lag(x, 1) should produce RPN: "x 1 lag over (...)"
        x("x 1 lag over (order by ts)", "lag(x, 1) over (order by ts)");
    }

    @Test
    public void testWindowFunctionUnterminatedOverClause() {
        // Missing closing parenthesis for OVER clause
        assertFail(
                "f(c) over (partition by b order by ts",
                35,
                "')' expected to close window specification"
        );
    }

    @Test
    public void testWindowFunctionWithArithmeticInCaseBranches() throws SqlException {
        // Window function with arithmetic operations in CASE branches
        x(" x 0 > row_number over (order by ts) 1 + row_number over (order by ts) 1 - case",
                "CASE WHEN x > 0 THEN row_number() OVER (ORDER BY ts) + 1 ELSE row_number() OVER (ORDER BY ts) - 1 END");
    }

    @Test
    public void testWindowFunctionWithCast() throws SqlException {
        // Window function with :: cast operator - no parentheses
        // RPN: window_func, type, cast_operator
        x("row_number over (order by ts) string ::",
                "row_number() over (order by ts)::string");
    }

    @Test
    public void testWindowFunctionWithCastInParens() throws SqlException {
        // Window function with :: cast operator - with outer parentheses
        x("row_number over (order by ts) string ::",
                "(row_number() over (order by ts))::string");
    }

    @Test
    public void testWindowFunctionWithOrderBy() throws SqlException {
        x("ts max over (order by ts)", "max(ts) over (order by ts)");
    }

    // Tests for window function with cast operator
    // ExpressionParser correctly parses these - the bug is in SqlParser

    @Test
    public void testWindowFunctionWithOrderByDesc() throws SqlException {
        x("ts max over (order by ts desc)", "max(ts) over (order by ts desc)");
    }

    @Test
    public void testWindowFunctionWithPartitionAndOrder() throws SqlException {
        x("x row_number over (partition by sym order by ts)", "row_number(x) over (partition by sym order by ts)");
    }

    @Test
    public void testWindowFunctionWithPartitionBy() throws SqlException {
        x("x row_number over (partition by x)", "row_number(x) over (partition by x)");
    }

    private void assertFail(String content, int pos, String contains) {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.testParseExpression(content, rpnBuilder);
            Assert.fail("expected exception");
        } catch (SqlException e) {
            // Empty contains means "show me what error I get" - always fail with details
            if (contains.isEmpty()) {
                Assert.fail("Position: " + e.getPosition() + ", Message: " + e.getFlyweightMessage());
            }
            assertEquals(pos, e.getPosition());
            if (!Chars.contains(e.getFlyweightMessage(), contains)) {
                Assert.fail(e.getMessage() + " does not contain '" + contains + '\'');
            }
        }
    }

    private void x(CharSequence expectedRpn, String content) throws SqlException {
        rpnBuilder.reset();
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.testParseExpression(content, rpnBuilder);
        }
        TestUtils.assertEquals(expectedRpn, rpnBuilder.rpn());
    }
}
