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

package io.questdb.test.griffin.engine.functions;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public final class ColumnKernelGenerator {
    static final String PATH = "src/main/java/io/questdb/griffin/batch/kernel/ColumnKernels.java";

    public static void main(String[] args) throws Exception {
        final Path file = Path.of(args[0]).resolve(PATH);
        Files.writeString(file, generate(Files.readString(file).split("package ", 2)[0]));
    }

    private static String encode(String type, String value) {
        return switch (type) {
            case "Float" -> "Float.floatToRawIntBits(" + value + ")";
            case "Double" -> "Double.doubleToRawLongBits(" + value + ")";
            case "Bool" -> value + " ? 1 : 0";
            default -> value;
        };
    }

    private static String decode(String type, String value) {
        return switch (type) {
            case "Byte", "Short", "Char", "Int", "IPv4" -> "(" + javaType(type) + ") " + value;
            case "Float" -> "Float.intBitsToFloat((int) " + value + ")";
            case "Double" -> "Double.longBitsToDouble(" + value + ")";
            case "Bool" -> value + " == 1";
            default -> value;
        };
    }

    private static String load(String type, String address) {
        return switch (type) {
            case "Int", "Float", "IPv4" -> "Unsafe.getInt(" + address + " + ((long) row << 2))";
            case "Long", "Double", "Date", "Timestamp" -> "Unsafe.getLong(" + address + " + ((long) row << 3))";
            case "Short" -> "Unsafe.getShort(" + address + " + ((long) row << 1))";
            case "Char" -> "Unsafe.getChar(" + address + " + ((long) row << 1))";
            case "Byte", "Bool" -> "Unsafe.getByte(" + address + " + row)";
            default -> throw new AssertionError(type);
        };
    }

    private static void loop(StringBuilder out, Op op, String left, String right, boolean constant) {
        if (constant) {
            out.append("                final long fixed = ").append(left.equals("fixed") ? "left" : "right").append(".get(0);\n");
        }
        out.append("                for (int row = 0; row < count; row++) {\n")
                .append("                    ").append(store(op.res, op.guard() != null && left.equals("left.get(row)") && right.equals("right.get(row)")
                        ? "get(left, right, row)" : "apply(" + left + ", " + right + ")")).append("\n")
                .append("                }\n");
    }

    private static String columnType(String type) {
        return "ColumnType." + switch (type) {
            case "IPv4" -> type;
            case "Bool" -> "BOOLEAN";
            default -> type.toUpperCase();
        };
    }

    private static String javaType(String type) {
        return switch (type) {
            case "IPv4" -> "int";
            case "Bool" -> "boolean";
            case "Date", "Timestamp" -> "long";
            default -> type.toLowerCase();
        };
    }

    private static String store(String type, String value) {
        return switch (type) {
            case "Int", "Float", "IPv4" -> "Unsafe.putInt(output + ((long) row << 2), (int) " + value + ");";
            case "Long", "Double" -> "Unsafe.putLong(output + ((long) row << 3), " + value + ");";
            case "Byte" -> "Unsafe.putByte(output + row, (byte) " + value + ");";
            case "Char" -> "Unsafe.putChar(output + ((long) row << 1), (char) " + value + ");";
            case "Short" -> "Unsafe.putShort(output + ((long) row << 1), (short) " + value + ");";
            case "Bool" -> "emit(output, selected, row, " + value + ");";
            default -> throw new AssertionError(type);
        };
    }

    private static void addMath(List<Op> ops) {
        for (String type : List.of("Byte", "Short", "Int", "Long", "Float", "Double")) {
            final boolean narrow = type.equals("Byte") || type.equals("Short");
            final boolean integral = type.equals("Int") || type.equals("Long");
            final String nil = "Numbers." + type.toUpperCase() + "_NULL";
            if (narrow) {
                ops.add(Op.math("Neg", type, "", "(" + type.toLowerCase() + ") -a"));
            }
            if (!type.equals("Byte") && !type.equals("Float")) {
                ops.add(Op.math("Abs", type, "", type.equals("Short") ? "(short) Math.abs(a)" : "Math.abs(a)"));
            }
            final String sign = switch (type) {
                case "Double" -> "a == 0 ? 0.0 : Math.signum(a)";
                case "Float" -> "Math.signum(a)";
                case "Int", "Long" -> "a == " + nil + " ? " + nil + " : "
                        + (type.equals("Int") ? "Integer" : type) + ".signum(a)";
                default -> "Integer.signum(a)";
            };
            ops.add(Op.math("Sign", type, "", sign));
            if (!narrow) {
                ops.add(Op.math("Rem", type, type, integral
                        ? "a == " + nil + " || b == " + nil + " || b == 0 ? " + nil + " : a % b" : "a % b"));
            }
            if (integral) {
                ops.add(Op.math("BitwiseNot", type, "", "a == " + nil + " ? " + nil + " : ~a"));
                for (String signOp : List.of("&", "|", "^")) {
                    final String operation = switch (signOp) { case "&" -> "And"; case "|" -> "Or"; default -> "Xor"; };
                    ops.add(Op.math("Bitwise" + operation, type, type,
                            "a == " + nil + " || b == " + nil + " ? " + nil + " : a " + signOp + " b"));
                }
            }
            if (type.equals("Float") || type.equals("Double")) {
                for (String method : List.of("ceil", "floor")) {
                    ops.add(Op.math(Character.toUpperCase(method.charAt(0)) + method.substring(1), type, "",
                            (type.equals("Float") ? "(float) " : "") + "Math." + method + "(a)"));
                }
            }
        }
        for (String symbol : List.of("acos", "asin", "atan", "cos", "sin", "tan", "exp", "ln", "log", "sqrt",
                "cot", "degrees", "radians", "atan2", "power")) {
            final String name = symbol.equals("power") ? "Pow" : Character.toUpperCase(symbol.charAt(0)) + symbol.substring(1);
            final String expression = switch (symbol) {
                case "acos", "asin", "atan", "cos", "sin", "tan" -> "StrictMath." + symbol + "(a)";
                case "exp", "sqrt" -> "Math." + symbol + "(a)";
                case "ln" -> "Math.log(a)";
                case "log" -> "Math.log10(a)";
                case "degrees", "radians" -> "Math.to" + name + "(a)";
                case "cot" -> "finite(1.0 / Math.tan(a))";
                case "atan2" -> "Math.atan2(a, b)";
                default -> "Math.pow(a, b)";
            };
            ops.add(Op.math(name, "Double", symbol.equals("atan2") || symbol.equals("power") ? "Double" : "", expression));
        }
        for (String symbol : List.of("&", "|")) {
            final String name = symbol.equals("&") ? "BitwiseAndIPv4" : "BitwiseOrIPv4";
            ops.add(new Op(name, "IPv4", "IPv4", "IPv4",
                    "a == Numbers.IPv4_NULL || b == Numbers.IPv4_NULL ? Numbers.IPv4_NULL : a " + symbol + " b"));
        }
        ops.add(new Op("BitwiseNotIPv4", "IPv4", "", "IPv4",
                "a == Numbers.IPv4_NULL ? Numbers.IPv4_NULL : ~a"));
        ops.add(new Op("IPv4MinusIPv4", "IPv4", "IPv4", "Long",
                "a == Numbers.IPv4_NULL || b == Numbers.IPv4_NULL ? Numbers.LONG_NULL : Numbers.ipv4ToLong(a) - Numbers.ipv4ToLong(b)"));
        ops.add(new Op("IPv4MinusInt", "IPv4", "Int", "IPv4",
                "b == Numbers.INT_NULL || Integer.compareUnsigned(a, b) <= 0 ? Numbers.IPv4_NULL : a - b"));
        ops.add(new Op("IPv4PlusInt", "IPv4", "Int", "IPv4",
                "a == Numbers.IPv4_NULL || b == Numbers.INT_NULL || (Numbers.ipv4ToLong(a) + b) >>> 32 != 0 ? Numbers.IPv4_NULL : a + b"));
        ops.add(new Op("IntPlusIPv4", "Int", "IPv4", "IPv4",
                "a == Numbers.INT_NULL || b == Numbers.IPv4_NULL ? Numbers.IPv4_NULL : a + b"));
        ops.add(new Op("RoundDoubleZeroScale", "Double", "", "Double",
                "Numbers.isFinite(a) ? Math.round(a) : Double.NaN"));
        for (String name : List.of("Round", "RoundDown", "RoundHalfEven", "RoundUp")) {
            final String symbol = switch (name) {
                case "Round" -> "round";
                case "RoundDown" -> "round_down";
                case "RoundHalfEven" -> "round_half_even";
                default -> "round_up";
            };
            final String method = name.equals("Round") ? "roundHalfUp" : Character.toLowerCase(name.charAt(0)) + name.substring(1);
            final int extra = name.equals("Round") || name.equals("RoundHalfEven") ? 2 : 0;
            final String sign = name.equals("Round") || name.equals("RoundHalfEven") ? "b > 0" : "b >= 0";
            ops.add(Op.math(name, "Double", "Int", "Numbers.isNull(a) ? a : b <= -Numbers.pow10max || b >= Numbers.pow10max - "
                    + extra + " ? Double.NaN : " + sign + " ? Numbers." + method + "PosScale(a, b) : Numbers." + method + "NegScale(a, -b)"));
        }
    }

    static String generate(String header) {
        final List<Op> ops = new ArrayList<>();
        for (String type : List.of("Int", "Long", "Float", "Double")) {
            final boolean integral = type.equals("Int") || type.equals("Long");
            final String nil = integral ? "Numbers." + type.toUpperCase() + "_NULL" : type + ".NaN";
            for (String symbol : List.of("+", "-", "*", "/")) {
                final String expression = "a " + symbol + " b";
                final String name = switch (symbol) { case "+" -> "Add"; case "-" -> "Sub"; case "*" -> "Mul"; default -> "Div"; };
                final String result = integral ? "a == " + nil + " || b == " + nil + (symbol.equals("/") ? " || b == 0" : "") + " ? " + nil + " : " + expression
                        : symbol.equals("/") ? "finite(a / b)" : expression;
                ops.add(new Op(name + type, type, type, type, result));
            }
            ops.add(new Op("Neg" + type, type, "", type, "-a"));
            if (integral) {
                addComparisons(ops, type, "a == b", "Numbers.lessThan(a, b, false)", "Numbers.lessThan(a, b, true)");
            } else if (type.equals("Double")) {
                addComparisons(ops, type, "Numbers.equals(a, b)", "!Numbers.equals(a, b) && a < b", "Numbers.equals(a, b) || a > b");
            }
        }
        for (String type : List.of("Byte", "Short", "Bool")) {
            addComparisons(ops, type, "a == b", null, null);
        }
        addComparisons(ops, "Char", "a == b", "a != 0 && b != 0 && a < b", "a != 0 && b != 0 && a >= b");
        for (String type : List.of("Date", "Timestamp")) {
            addComparisons(ops, type, "a == b", "Numbers.lessThan(a, b, false)", "Numbers.lessThan(a, b, true)");
        }
        addComparisons(ops, "IPv4", "a == b", "Numbers.lessThanIPv4(a, b, false)", "Numbers.lessThanIPv4(a, b, true)");
        ops.add(new Op("And", "Bool", "Bool", "Bool", "a && b"));
        ops.add(new Op("Or", "Bool", "Bool", "Bool", "a || b"));
        ops.add(new Op("Not", "Bool", "", "Bool", "!a"));
        addMath(ops);
        final List<Op> casts = List.of(
                new Op("CastShortChar", "Short", "", "Char", "(char) a"),
                new Op("CastIntFloat", "Int", "", "Float", "Numbers.intToFloat(a)"),
                new Op("CastLongFloat", "Long", "", "Float", "Numbers.longToFloat(a)"),
                new Op("CastIntLong", "Int", "", "Long", "Numbers.intToLong(a)"),
                new Op("CastIntDouble", "Int", "", "Double", "Numbers.intToDouble(a)"),
                new Op("CastLongDouble", "Long", "", "Double", "a == Numbers.LONG_NULL ? Double.NaN : (double) a"),
                new Op("CastFloatDouble", "Float", "", "Double", "a")
        );
        ops.addAll(casts);
        final StringBuilder out = new StringBuilder(header).append("""
                package io.questdb.griffin.batch.kernel;

                import io.questdb.cairo.ColumnType;
                import io.questdb.griffin.ScalarLowering;
                import io.questdb.griffin.batch.FixedWidthKernel;
                import io.questdb.std.DirectIntList;
                import io.questdb.std.Numbers;
                import io.questdb.std.Unsafe;
                import org.jetbrains.annotations.Nullable;

                // Generated by ColumnKernelGenerator.
                public enum ColumnKernels {
                """);
        for (int i = 0; i < ops.size(); i++) {
            final Op op = ops.get(i);
            out.append("    ").append(op.name).append("(")
                    .append(columnType(op.left)).append(", ").append(op.right.isEmpty() ? "ColumnType.UNDEFINED" : columnType(op.right))
                    .append(") {\n        @Override\n        public long apply(long x, long y) {\n            final ")
                    .append(javaType(op.left)).append(" a = ").append(decode(op.left, "x")).append(";\n");
            if (!op.right.isEmpty()) out.append("            final ").append(javaType(op.right)).append(" b = ").append(decode(op.right, "y")).append(";\n");
            out.append("            return ").append(encode(op.res, op.expr)).append(";\n        }\n\n");
            final Guard guard = op.guard();
            if (guard != null) {
                out.append("        @Override\n        public boolean ").append(guard.alwaysReadsLeft ? "alwaysReadsRight" : "alwaysReadsLeft")
                        .append("() {\n            return false;\n        }\n\n");
                out.append("        @Override\n        public long get(FixedWidthKernel left, FixedWidthKernel right, int row) {\n            ")
                        .append(guard.expression).append("\n        }\n\n");
            }
            if (op.res.equals("Bool")) {
                if (op.name.equals("And")) {
                    out.append("""
                                    @Override
                                    public void filter(FixedWidthKernel left, FixedWidthKernel right, DirectIntList rows, long from) {
                                        if (left.column(ColumnType.BOOLEAN) == null) {
                                            super.filter(left, right, rows, from);
                                        } else {
                                            left.filterSelected(rows, from);
                                            right.filterSelected(rows, from);
                                        }
                                    }

                                    @Override
                                    public void select(FixedWidthKernel left, FixedWidthKernel right, int count, DirectIntList matches) {
                                        if (left.column(ColumnType.BOOLEAN) == null) {
                                            super.select(left, right, count, matches);
                                        } else {
                                            final long start = matches.size();
                                            left.select(count, matches);
                                            right.filterSelected(matches, start);
                                        }
                                    }

                            """);
                } else {
                    filter(out, op);
                }
            }
            out.append("        @Override\n        public void run(FixedWidthKernel left, FixedWidthKernel right, int count, long output, DirectIntList selected) {\n")
                    .append("            final long a = left.flatAddress(leftType);\n");
            if (op.right.isEmpty()) {
                out.append("            if (a != 0) {\n");
                loop(out, op, load(op.left, "a"), "0", false);
                out.append("            } else {\n");
                loop(out, op, "left.get(row)", "0", false);
            } else {
                out.append("            final long b = right.flatAddress(rightType);\n            if (a != 0 && b != 0) {\n");
                loop(out, op, load(op.left, "a"), load(op.right, "b"), false);
                out.append("            } else if (a != 0 && right.isConstant()) {\n");
                loop(out, op, load(op.left, "a"), "fixed", true);
                out.append("            } else if (b != 0 && left.isConstant()) {\n");
                loop(out, op, "fixed", load(op.right, "b"), true);
                out.append("            } else {\n");
                loop(out, op, "left.get(row)", "right.get(row)", false);
            }
            out.append("            }\n        }\n    }").append(i + 1 == ops.size() ? ";\n" : ",\n");
        }
        out.append("""

                    public final int leftType;
                    public final int rightType;

                    ColumnKernels(int leftType, int rightType) {
                        this.leftType = leftType;
                        this.rightType = rightType;
                    }

                    /** The conversion kernel an argument getter applies from the {@code from} to the {@code to} type tag. */
                    public static @Nullable ColumnKernels conversion(int from, int to) {
                        return switch (to) {
                """);
        conversions(out, casts);
        out.append("""
                            default -> null;
                        };
                    }

                    /** The kernel of the operation a bound overload declares, in its registered negation. */
                    public static @Nullable ColumnKernels of(ScalarLowering.Operation operation, boolean negated) {
                        return switch (operation) {
                """);
        for (Op op : ops) {
            if (op.operation() != null && !op.isNegated()) {
                final Op negation = ops.stream().filter(o -> op.operation().equals(o.operation()) && o.isNegated()).findFirst().orElse(null);
                out.append("            case ").append(op.operation()).append(" -> ")
                        .append(negation == null ? op.name : "negated ? " + negation.name + " : " + op.name).append(";\n");
            }
        }
        out.append("""
                            default -> null;
                        };
                    }

                    public abstract long apply(long x, long y);

                    public boolean alwaysReadsLeft() {
                        return true;
                    }

                    public boolean alwaysReadsRight() {
                        return true;
                    }

                    /** Filters the selected logical rows from {@code from} in place, keeping their order, duplicates and the prefix before a failing row. */
                    public void filter(FixedWidthKernel left, FixedWidthKernel right, DirectIntList rows, long from) {
                        long kept = from;
                        try {
                            for (long i = from, n = rows.size(); i < n; i++) {
                                final int row = rows.get(i);
                                if (get(left, right, row) != 0) {
                                    rows.set(kept++, row);
                                }
                            }
                        } finally {
                            rows.setPos(kept);
                        }
                    }

                    public long get(FixedWidthKernel left, FixedWidthKernel right, int row) {
                        return apply(left.get(row), right == null ? 0 : right.get(row));
                    }

                    public int maxScaleExclusive() {
                        return switch (this) {
                            case RoundDouble, RoundHalfEvenDouble -> Numbers.pow10max - 2;
                            case RoundDownDouble, RoundUpDouble -> Numbers.pow10max;
                            default -> 0;
                        };
                    }

                    public abstract void run(FixedWidthKernel left, FixedWidthKernel right, int count, long output, DirectIntList selected);

                    public void select(FixedWidthKernel left, FixedWidthKernel right, int count, DirectIntList matches) {
                        run(left, right, count, 0, matches);
                    }

                    private static void emit(long output, DirectIntList selected, int row, long value) {
                        if (selected == null) {
                            Unsafe.putByte(output + row, (byte) value);
                        } else if (value != 0) {
                            selected.add(row);
                        }
                    }

                    private static double finite(double value) {
                        return Numbers.isFinite(value) ? value : Double.NaN;
                    }

                    private static float finite(float value) {
                        return Numbers.isFinite(value) ? value : Float.NaN;
                    }

                }
                """);
        return out.toString();
    }

    private static void addComparisons(List<Op> ops, String type, String equal, String less, String notLess) {
        ops.add(new Op("Eq" + type, type, type, "Bool", equal));
        ops.add(new Op("Ne" + type, type, type, "Bool", "!(" + equal + ")"));
        if (less != null) {
            ops.add(new Op("Lt" + type, type, type, "Bool", less));
            ops.add(new Op("Ge" + type, type, type, "Bool", notLess));
        }
    }

    private static void conversions(StringBuilder out, List<Op> casts) {
        final String[][] sources = {
                {"CastShortChar", "SHORT"},
                {"CastIntLong", "INT"},
                {"CastIntFloat", "BYTE", "SHORT", "INT"},
                {"CastLongFloat", "LONG", "DATE", "TIMESTAMP"},
                {"CastIntDouble", "BYTE", "SHORT", "INT"},
                {"CastLongDouble", "LONG", "DATE", "TIMESTAMP"},
                {"CastFloatDouble", "FLOAT"}
        };
        for (String target : List.of("CHAR", "LONG", "FLOAT", "DOUBLE")) {
            out.append("            case ColumnType.").append(target).append(" -> switch (from) {\n");
            for (Op cast : casts) {
                if (columnType(cast.res).equals("ColumnType." + target)) {
                    for (String[] entry : sources) {
                        if (entry[0].equals(cast.name)) {
                            out.append("                case ");
                            for (int i = 1; i < entry.length; i++) {
                                out.append(i > 1 ? ", " : "").append("ColumnType.").append(entry[i]);
                            }
                            out.append(" -> ").append(cast.name).append(";\n");
                        }
                    }
                }
            }
            out.append("                default -> null;\n            };\n");
        }
    }

    private static void filter(StringBuilder out, Op op) {
        out.append("        @Override\n        public void filter(FixedWidthKernel left, FixedWidthKernel right, DirectIntList rows, long from) {\n")
                .append("            final long a = left.flatAddress(leftType);\n");
        if (!op.right.isEmpty()) {
            out.append("            final long b = right.flatAddress(rightType);\n");
        }
        out.append("            long kept = from;\n            try {\n");
        if (op.right.isEmpty()) {
            out.append("                if (a != 0) {\n");
            filterLoop(out, "apply(" + load(op.left, "a") + ", 0)", false, null);
            out.append("                } else {\n");
            filterLoop(out, "get(left, right, row)", false, null);
        } else {
            out.append("                if (a != 0 && b != 0) {\n");
            filterLoop(out, "apply(" + load(op.left, "a") + ", " + load(op.right, "b") + ")", false, null);
            out.append("                } else if (a != 0 && right.isConstant()) {\n");
            filterLoop(out, "apply(" + load(op.left, "a") + ", fixed)", true, "right");
            out.append("                } else if (b != 0 && left.isConstant()) {\n");
            filterLoop(out, "apply(fixed, " + load(op.right, "b") + ")", true, "left");
            out.append("                } else {\n");
            filterLoop(out, "get(left, right, row)", false, null);
        }
        out.append("                }\n            } finally {\n                rows.setPos(kept);\n            }\n        }\n\n");
    }

    private static void filterLoop(StringBuilder out, String value, boolean constant, String fixed) {
        if (constant) {
            out.append("                    final long fixed = ").append(fixed).append(".get(0);\n");
        }
        out.append("                    for (long i = from, n = rows.size(); i < n; i++) {\n")
                .append("                        final int row = rows.get(i);\n")
                .append("                        if (").append(value).append(" != 0) {\n")
                .append("                            rows.set(kept++, row);\n")
                .append("                        }\n                    }\n");
    }

    private record Guard(boolean alwaysReadsLeft, String expression) {
    }

    private record Op(String name, String left, String right, String res, String expr) {
        static Op math(String name, String left, String right, String expression) {
            return new Op(name + left, left, right, left, expression);
        }

        Guard guard() {
            return switch (name) {
                case "And" -> new Guard(true, "return left.get(row) != 0 && right.get(row) != 0 ? 1 : 0;");
                case "Or" -> new Guard(true, "return left.get(row) != 0 || right.get(row) != 0 ? 1 : 0;");
                case "RemInt" -> new Guard(true, "final long x = left.get(row);\n            return x == Numbers.INT_NULL ? x : apply(x, right.get(row));");
                case "RemLong" -> new Guard(false, "final long y = right.get(row);\n            return y == 0 || y == Numbers.LONG_NULL ? Numbers.LONG_NULL : apply(left.get(row), y);");
                case "RoundDouble", "RoundDownDouble", "RoundHalfEvenDouble", "RoundUpDouble" ->
                        new Guard(true, "final long x = left.get(row);\n            return Numbers.isNull(Double.longBitsToDouble(x)) ? x : apply(x, right.get(row));");
                default -> null;
            };
        }

        boolean isNegated() {
            return name.startsWith("Ne") && !name.startsWith("Neg") || name.startsWith("Ge");
        }

        /** The operation of the factory this kernel implements, or null for a conversion the binding inserts. */
        String operation() {
            if (name.startsWith("Cast")) {
                return null;
            }
            final String base = isNegated() ? (name.startsWith("Ne") ? "Eq" : "Lt") + name.substring(2) : name;
            final String type = base.replaceFirst("^(Eq|Lt)", "");
            if (base.startsWith("Eq") || base.startsWith("Lt")) {
                return base.substring(0, 2).toUpperCase() + "_" + (type.equals("Bool") ? "BOOLEAN" : type.equals("IPv4") ? "IPV4" : type.toUpperCase());
            }
            return switch (name) {
                case "AcosDouble", "AsinDouble", "AtanDouble", "Atan2Double", "CosDouble", "CotDouble", "DegreesDouble", "ExpDouble", "LnDouble",
                     "LogDouble", "RadiansDouble", "SinDouble", "SqrtDouble", "TanDouble" -> name.substring(0, name.length() - 6).toUpperCase();
                case "PowDouble" -> "POWER";
                default -> name.replaceAll("([a-z0-9])([A-Z])", "$1_$2").toUpperCase().replace("I_PV4", "IPV4");
            };
        }
    }
}
