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

package io.questdb.test.griffin.fuzz.expr;

import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.griffin.fuzz.FuzzColumn;
import io.questdb.test.griffin.fuzz.types.ColumnKind;
import io.questdb.test.griffin.fuzz.types.DecimalType;
import io.questdb.test.griffin.fuzz.types.DoubleArrayType;
import io.questdb.test.griffin.fuzz.types.FuzzColumnType;
import io.questdb.test.griffin.fuzz.types.FuzzColumnTypes;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.Long256Type;
import io.questdb.test.griffin.fuzz.types.LongType;
import io.questdb.test.griffin.fuzz.types.UuidType;

/**
 * Builds typed {@link FuzzExpr} trees over a fixed column list. The
 * entry points are {@link #generateAnyKind()} for projection slots where
 * any result is fine, and {@link #generateOfKind(ColumnKind)} for slots
 * that need a specific kind (e.g. a numeric aggregate argument).
 * <p>
 * The grammar is deliberately narrow to keep noise down:
 * <ul>
 *     <li>column ref;</li>
 *     <li>typed constant;</li>
 *     <li>arithmetic {@code a op b} where both sides are numeric;</li>
 *     <li>curated single-arg function call (abs, length, upper, ...);</li>
 *     <li>cast {@code inner::TYPE} or {@code cast(inner AS TYPE)} to a target kind,
 *     provided a numeric expression can be cast to it at all -- see
 *     {@link #castTargetFromNumeric(ColumnKind)};</li>
 *     <li>searched or simple {@code CASE} of any kind -- see {@link #generateCase};</li>
 *     <li>{@code extract(part FROM temporal)};</li>
 *     <li>in an operand or argument slot, now and then an all-NULL CASE,
 *     bare or cast to a type of the slot's kind -- see
 *     {@link NullCaseExpr}.</li>
 * </ul>
 * CASE, extract and the cast keyword form also have a plain spelling, see
 * {@link BindContext#plainSpelling()}.
 */
public final class ExpressionGenerator {

    private static final String[] ARITH_OPS = {"+", "-", "*"};
    private static final String[] EXTRACT_PARTS = {
            "century", "day", "decade", "dow", "doy", "epoch", "hour", "isodow", "isoyear", "microseconds",
            "millennium", "milliseconds", "minute", "month", "nanoseconds", "quarter", "second", "week", "year"
    };
    private static final FunctionSpec[] FUNCTIONS = {
            new FunctionSpec("abs", ColumnKind.NUMERIC, ColumnKind.NUMERIC),
            new FunctionSpec("length", ColumnKind.STRING_LIKE, ColumnKind.NUMERIC),
            new FunctionSpec("upper", ColumnKind.STRING_LIKE, ColumnKind.STRING_LIKE),
            new FunctionSpec("lower", ColumnKind.STRING_LIKE, ColumnKind.STRING_LIKE),
    };
    // One operand or argument slot in this many gets an all-NULL CASE.
    private static final int NULL_CASE_ODDS = 16;

    private final ObjList<FuzzColumn> columns;
    private final int maxDepth;
    private final String qualifier;
    private final Rnd rnd;

    public ExpressionGenerator(Rnd rnd, ObjList<FuzzColumn> columns, String qualifier, int maxDepth) {
        this.rnd = rnd;
        this.columns = columns;
        this.qualifier = qualifier;
        this.maxDepth = maxDepth;
    }

    /**
     * Any-kind expression suitable for a projection slot that doesn't
     * constrain the result type. Biased towards plain column refs so the
     * corpus still exercises bare-column projections often.
     */
    public FuzzExpr generateAnyKind() {
        if (rnd.nextInt(3) == 0) {
            return generateLeafAny();
        }
        ColumnKind kind = ColumnKind.values()[rnd.nextInt(ColumnKind.values().length)];
        return generateOfKind(kind, 0);
    }

    public FuzzExpr generateOfKind(ColumnKind kind) {
        return generateOfKind(kind, 0);
    }

    /**
     * Draws the identifier kind for a slot the caller is about to fill with
     * {@link #generateOfKind(ColumnKind)}: one this generator's column list
     * carries, or -- when it carries none of the three -- any of them, via
     * {@link ColumnKind#randomIdentifier}. A kind carried by several columns is
     * that much likelier to come up, the way the leaf picked uniformly among
     * all identifier columns while UUID, IPv4 and LONG256 shared one kind.
     * <p>
     * A picker that drew one of the three blind sent the slot to a kind the
     * table has no column of, and {@link #generateLeafOfKind} answers that with
     * a literal constant -- a GROUP BY key that collapses every row into one
     * bucket. Of the tables {@code FuzzTableFactory} deals, 41% carry exactly
     * one identifier type, 32% carry two and 18% carry none, so a blind draw
     * missed most of the time: over 249_818 such tables, 26.2% of identifier
     * key-slot draws reached a real column, against 48.9% once the draw follows
     * the table. The shared kind gave 45.7% on the same corpus; the table-aware
     * draw comes out slightly above it because UUID no longer spends draws on
     * the {@code (<numeric>)::UUID} cast that never compiled -- see
     * {@link #castTargetFromNumeric}.
     * <p>
     * The draw belongs HERE, in the kind picker, rather than in
     * {@link #generateLeafOfKind}. A leaf that substituted another identifier
     * kind for the one it was handed would break the promise
     * {@code generateOfKind(kind)} makes to its caller, and
     * {@code PredicateGenerator.appendComparison} rests on that promise: it
     * draws both operands of a comparison from a single kind, and the three
     * identifier types are mutually incomparable, so a substituting leaf would
     * put {@code uuidCol < ipv4Literal} back into the corpus -- the very noise
     * that splitting the kinds removed. Settling the kind before generation
     * starts leaves every comparison type-coherent by construction.
     */
    public ColumnKind pickIdentifierKind() {
        int carried = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i).getType().getKind().isIdentifier()) {
                carried++;
            }
        }
        if (carried == 0) {
            return ColumnKind.randomIdentifier(rnd);
        }
        int pick = rnd.nextInt(carried);
        for (int i = 0, n = columns.size(); i < n; i++) {
            ColumnKind kind = columns.getQuick(i).getType().getKind();
            if (kind.isIdentifier() && pick-- == 0) {
                return kind;
            }
        }
        throw new AssertionError("the counting pass found identifier columns the picking pass did not");
    }

    private FuzzExpr generateLeafAny() {
        if (columns.size() > 0 && rnd.nextInt(5) != 0) {
            FuzzColumn col = columns.getQuick(rnd.nextInt(columns.size()));
            return new ColumnRefExpr(rnd, col, qualifier);
        }
        // fall back to a numeric constant
        return new ConstantExpr(ColumnKind.NUMERIC, Integer.toString(rnd.nextInt(2_000) - 1_000));
    }

    private FuzzExpr generateLeafOfKind(ColumnKind target) {
        // Prefer an existing column of the right kind if we have one.
        ObjList<FuzzColumn> matching = columnsOfKind(target);
        if (matching.size() > 0 && rnd.nextInt(3) != 0) {
            FuzzColumn col = matching.getQuick(rnd.nextInt(matching.size()));
            return new ColumnRefExpr(rnd, col, qualifier);
        }
        // Otherwise pick a constant whose type matches the kind.
        FuzzColumnType type = FuzzColumnTypes.pickOfKind(rnd, target);
        if (type != null) {
            return new ConstantExpr(target, type.generateConstant(rnd));
        }
        // Last resort: any column ref. Slot consumers tolerate kind noise.
        return generateLeafAny();
    }

    private FuzzExpr generateNullCase(ColumnKind target) {
        FuzzColumn col = columns.getQuick(rnd.nextInt(columns.size()));
        // pickOfKind() answers null for a kind no type has, which leaves the CASE bare
        FuzzColumnType castType = rnd.nextBoolean() ? FuzzColumnTypes.pickOfKind(rnd, target) : null;
        return new NullCaseExpr(new ColumnRefExpr(rnd, col, qualifier), target, castType);
    }

    private FuzzExpr generateOfKind(ColumnKind target, int depth) {
        if (depth > 0 && columns.size() > 0 && rnd.nextInt(NULL_CASE_ODDS) == 0) {
            return generateNullCase(target);
        }
        if (depth >= maxDepth || rnd.nextInt(3) == 0) {
            return generateLeafOfKind(target);
        }
        int choice = rnd.nextInt(6);
        if (choice == 0 && target == ColumnKind.NUMERIC) {
            String op = ARITH_OPS[rnd.nextInt(ARITH_OPS.length)];
            return new ArithmeticExpr(
                    generateOfKind(ColumnKind.NUMERIC, depth + 1),
                    op,
                    generateOfKind(ColumnKind.NUMERIC, depth + 1)
            );
        }
        if (choice == 1) {
            FunctionSpec fn = pickFunctionProducing(target);
            if (fn != null) {
                return new FunctionCallExpr(fn.name, fn.resultKind, generateOfKind(fn.argKind, depth + 1));
            }
        }
        if (choice == 2) {
            FuzzColumnType castTarget = castTargetFromNumeric(target);
            if (castTarget != null) {
                return new CastExpr(generateOfKind(ColumnKind.NUMERIC, depth + 1), castTarget, rnd.nextBoolean());
            }
        }
        if (choice == 3) {
            return generateCase(target, depth + 1);
        }
        if (choice == 4 && target == ColumnKind.NUMERIC) {
            String part = EXTRACT_PARTS[rnd.nextInt(EXTRACT_PARTS.length)];
            return new ExtractExpr(part, generateOfKind(ColumnKind.TEMPORAL, depth + 1));
        }
        return generateLeafOfKind(target);
    }

    /**
     * A CASE whose values are of the {@code target} kind, with one or two WHEN branches and an
     * optional ELSE. Half of them take the simple form over an operand from
     * {@link #generateCaseOperand}; the rest take the searched form with {@code lhs > rhs}
     * conditions. A third of the simple forms have five to eight branches instead, more keys than
     * {@code switch()} compares one by one before it looks a DOUBLE operand up by hash. The keys
     * of the simple form are distinct, see {@link #generateCaseKey}. They never become bind
     * variables: {@code switch()} accepts only constant keys, so a bound key would fail the bind
     * form alone.
     */
    private FuzzExpr generateCase(ColumnKind target, int depth) {
        final CaseOperand operand = rnd.nextBoolean() ? generateCaseOperand(depth) : null;
        final ObjList<FuzzExpr> whens = new ObjList<>();
        final ObjList<FuzzExpr> thens = new ObjList<>();
        final ObjList<String> keys = new ObjList<>();
        int key = rnd.nextInt(4) - 2;
        final int branchCount = operand != null && rnd.nextInt(3) == 0 ? 5 + rnd.nextInt(4) : 1 + rnd.nextInt(2);
        for (int i = 0; i < branchCount; i++) {
            if (operand != null) {
                whens.add(generateCaseKey(operand.keyType(), key, keys));
                key += 1 + rnd.nextInt(3);
            } else {
                whens.add(new CaseExpr.GreaterThan(
                        generateOfKind(ColumnKind.NUMERIC, depth),
                        generateOfKind(ColumnKind.NUMERIC, depth)
                ));
            }
            thens.add(generateOfKind(target, depth));
        }
        final FuzzExpr elseValue = rnd.nextBoolean() ? generateOfKind(target, depth) : null;
        return new CaseExpr(target, operand != null ? operand.operand() : null, whens, thens, elseValue);
    }

    /**
     * A key of the simple CASE, distinct under {@code =} from the {@code earlierKeys}. A numeric
     * operand gets the INT literal {@code key}; the keys run upwards from around -1, the default
     * empty-slot key of the hash maps behind {@code switch()}. An operand that {@code switch()}
     * matches as {@code =} does gets a key that {@code switch()} converts as {@code =} does:
     * <ul>
     *     <li>DECIMAL: {@code key}, or the fraction {@code key.5m} that no integer key equals;</li>
     *     <li>LONG256: {@code key + 2}, which an integer cast to LONG256 can hold, as a LONG256
     *     literal or as text;</li>
     *     <li>UUID: a UUID as text, which is NULL now and then;</li>
     *     <li>DOUBLE[]: an array of either dimensionality, or {@code ARRAY[]}; never NULL, which
     *     {@code =} does not compare with an array.</li>
     * </ul>
     */
    private ConstantExpr generateCaseKey(FuzzColumnType operandType, int key, ObjList<String> earlierKeys) {
        if (operandType == null) {
            return new ConstantExpr(ColumnKind.NUMERIC, Integer.toString(key));
        }
        String literal;
        do {
            literal = switch (operandType.getKind()) {
                case DECIMAL -> rnd.nextBoolean() ? Integer.toString(key) : key + ".5m";
                case LONG256 -> String.format(rnd.nextBoolean() ? "0x%02x" : "'0x%02x'", key + 2);
                case UUID -> UuidType.INSTANCE.randomLiteral(rnd);
                default -> rnd.nextInt(4) == 0 ? "ARRAY[]" : DoubleArrayType.random(rnd).randomLiteral(rnd);
            };
        } while (earlierKeys.contains(literal));
        earlierKeys.add(literal);
        return new ConstantExpr(operandType.getKind(), literal);
    }

    /**
     * The operand of a simple CASE, with the type of the keys it takes: a numeric operand from
     * {@link #generateNumericCaseOperand}, or one time in three an operand that {@code switch()}
     * matches as {@code =} does:
     * <ul>
     *     <li>a numeric operand cast to DECIMAL or LONG256, which takes the values of integer keys.
     *     Before the cast to a DECIMAL type with fewer than 18 integer digits, the remainder of
     *     the operand's division by the type's range keeps the cast from failing on most rows;</li>
     *     <li>a DECIMAL, UUID, LONG256 or DOUBLE[] column, half of the time cast to its own type.
     *     The plain spelling turns a CASE whose WHEN conditions compare a column with constants
     *     into {@code switch()}, but compares a cast with {@code =}.</li>
     * </ul>
     */
    private CaseOperand generateCaseOperand(int depth) {
        if (rnd.nextInt(3) == 0) {
            switch (rnd.nextInt(3)) {
                case 0 -> {
                    final DecimalType type = DecimalType.random(rnd);
                    FuzzExpr operand = generateNumericCaseOperand(depth + 1);
                    if (type.getIntegerDigits() < 18) {
                        final String range = "1" + "0".repeat(type.getIntegerDigits());
                        operand = new ArithmeticExpr(operand, "%", new ConstantExpr(ColumnKind.NUMERIC, range));
                    }
                    return new CaseOperand(new CastExpr(operand, type, rnd.nextBoolean()), type);
                }
                case 1 -> {
                    return new CaseOperand(
                            new CastExpr(generateNumericCaseOperand(depth + 1), Long256Type.INSTANCE, rnd.nextBoolean()),
                            Long256Type.INSTANCE
                    );
                }
                default -> {
                    final ObjList<FuzzColumn> keyed = new ObjList<>();
                    for (int i = 0, n = columns.size(); i < n; i++) {
                        final FuzzColumn column = columns.getQuick(i);
                        switch (column.getType().getKind()) {
                            case DECIMAL, UUID, LONG256, ARRAY -> keyed.add(column);
                            default -> {
                            }
                        }
                    }
                    if (keyed.size() > 0) {
                        final FuzzColumn column = keyed.getQuick(rnd.nextInt(keyed.size()));
                        final FuzzExpr ref = new ColumnRefExpr(rnd, column, qualifier);
                        return new CaseOperand(
                                rnd.nextBoolean() ? new CastExpr(ref, column.getType(), rnd.nextBoolean()) : ref,
                                column.getType()
                        );
                    }
                }
            }
        }
        return new CaseOperand(generateNumericCaseOperand(depth), null);
    }

    /**
     * A numeric operand of a simple CASE: a function call, a cast, a column or a constant, which
     * can be negative or NULL. {@code round(x) * -1.0} gives a DOUBLE that the integer keys can
     * match, -0.0 among them.
     */
    private FuzzExpr generateNumericCaseOperand(int depth) {
        if (depth < maxDepth) {
            switch (rnd.nextInt(6)) {
                case 0 -> {
                    return new ExtractExpr(EXTRACT_PARTS[rnd.nextInt(EXTRACT_PARTS.length)], generateOfKind(ColumnKind.TEMPORAL, depth + 1));
                }
                case 1 -> {
                    return new FunctionCallExpr("length", ColumnKind.NUMERIC, generateOfKind(ColumnKind.STRING_LIKE, depth + 1));
                }
                case 2 -> {
                    return new FunctionCallExpr("abs", ColumnKind.NUMERIC, generateNumericCaseOperand(depth + 1));
                }
                case 3 -> {
                    return new CastExpr(generateOfKind(ColumnKind.NUMERIC, depth + 1), LongType.INSTANCE, rnd.nextBoolean());
                }
                case 4 -> {
                    return new ArithmeticExpr(
                            new FunctionCallExpr("round", ColumnKind.NUMERIC, generateOfKind(ColumnKind.NUMERIC, depth + 1)),
                            "*",
                            new ConstantExpr(ColumnKind.NUMERIC, "-1.0")
                    );
                }
                default -> {
                }
            }
        }
        if (rnd.nextInt(8) == 0) {
            // switch() picks a NULL operand's branch at compile time, apart from the others
            return new ConstantExpr(ColumnKind.NUMERIC, "null");
        }
        final ObjList<FuzzColumn> numbers = new ObjList<>();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final FuzzColumn column = columns.getQuick(i);
            switch (column.getType().getDdl()) {
                case "BYTE", "SHORT", "INT", "LONG", "FLOAT", "DOUBLE" -> numbers.add(column);
                default -> {
                }
            }
        }
        if (numbers.size() > 0 && rnd.nextBoolean()) {
            return new ColumnRefExpr(rnd, numbers.getQuick(rnd.nextInt(numbers.size())), qualifier);
        }
        return new ConstantExpr(ColumnKind.NUMERIC, IntType.INSTANCE.generateConstant(rnd));
    }

    /**
     * Type for the {@code (<numeric>)::TYPE} arm of {@link #generateOfKind},
     * or null when no cast reaches {@code target} from a numeric expression
     * and the arm has to fall through to a leaf instead.
     * <p>
     * UUID is the one such kind. QuestDB registers exactly two casts producing
     * a UUID -- {@code CastStrToUuidFunctionFactory} and
     * {@code CastVarcharToUuidFunctionFactory} -- so every
     * {@code (<numeric>)::UUID} this arm could emit dies with "there is no
     * matching function `cast` with the argument types: (INT, UUID)", and the
     * oracle throws the whole generated query away as an expected skip.
     * Measured over 2000 predicates on a schema carrying one column of each
     * type: 478 failed to compile and 126 of those -- 26% of every failure --
     * were this cast. It costs no coverage to drop: the shape never compiled,
     * and {@link #generateLeafOfKind} still fills a UUID slot with a column
     * reference or a UUID literal.
     * <p>
     * The exclusion sits here rather than in
     * {@link FuzzColumnTypes#pickOfKind}, which {@link #generateLeafOfKind}
     * also calls -- to pick the type whose {@code generateConstant} spells the
     * UUID literal. Excluding UUID there would take the literal away too and
     * leave a UUID slot filled by an any-kind column reference.
     */
    private FuzzColumnType castTargetFromNumeric(ColumnKind target) {
        if (target == ColumnKind.UUID) {
            return null;
        }
        return FuzzColumnTypes.pickOfKind(rnd, target);
    }

    private ObjList<FuzzColumn> columnsOfKind(ColumnKind kind) {
        ObjList<FuzzColumn> out = new ObjList<>();
        for (int i = 0, n = columns.size(); i < n; i++) {
            FuzzColumn c = columns.getQuick(i);
            if (c.getType().getKind() == kind) {
                out.add(c);
            }
        }
        return out;
    }

    private FunctionSpec pickFunctionProducing(ColumnKind target) {
        ObjList<FunctionSpec> matches = new ObjList<>();
        for (FunctionSpec f : FUNCTIONS) {
            if (f.resultKind == target) {
                matches.add(f);
            }
        }
        if (matches.size() == 0) {
            return null;
        }
        return matches.get(rnd.nextInt(matches.size()));
    }

    /**
     * The operand of a simple CASE and the type of its keys, null for INT keys.
     */
    private record CaseOperand(FuzzExpr operand, FuzzColumnType keyType) {
    }

    private static final class FunctionSpec {
        final ColumnKind argKind;
        final String name;
        final ColumnKind resultKind;

        FunctionSpec(String name, ColumnKind argKind, ColumnKind resultKind) {
            this.name = name;
            this.argKind = argKind;
            this.resultKind = resultKind;
        }
    }
}
