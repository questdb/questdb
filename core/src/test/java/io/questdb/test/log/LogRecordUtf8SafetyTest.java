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

package io.questdb.test.log;

import io.questdb.ServerMain;
import io.questdb.cairo.TimestampDriver;
import io.questdb.log.HeapLogRecordUtf8Sink;
import io.questdb.log.Log;
import io.questdb.log.LogRecord;
import io.questdb.log.LogRecordUtf8Sink;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8Sink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassModel;
import java.lang.classfile.CodeElement;
import java.lang.classfile.CodeModel;
import java.lang.classfile.Instruction;
import java.lang.classfile.Label;
import java.lang.classfile.MethodModel;
import java.lang.classfile.Opcode;
import java.lang.classfile.TypeKind;
import java.lang.classfile.attribute.CodeAttribute;
import java.lang.classfile.constantpool.ClassEntry;
import java.lang.classfile.constantpool.ConstantPool;
import java.lang.classfile.constantpool.IntegerEntry;
import java.lang.classfile.constantpool.MethodHandleEntry;
import java.lang.classfile.constantpool.NameAndTypeEntry;
import java.lang.classfile.constantpool.PoolEntry;
import java.lang.classfile.constantpool.StringEntry;
import java.lang.classfile.constantpool.Utf8Entry;
import java.lang.classfile.instruction.ArrayLoadInstruction;
import java.lang.classfile.instruction.ArrayStoreInstruction;
import java.lang.classfile.instruction.BranchInstruction;
import java.lang.classfile.instruction.ConstantInstruction;
import java.lang.classfile.instruction.ConvertInstruction;
import java.lang.classfile.instruction.DiscontinuedInstruction;
import java.lang.classfile.instruction.ExceptionCatch;
import java.lang.classfile.instruction.FieldInstruction;
import java.lang.classfile.instruction.IncrementInstruction;
import java.lang.classfile.instruction.InvokeDynamicInstruction;
import java.lang.classfile.instruction.InvokeInstruction;
import java.lang.classfile.instruction.LabelTarget;
import java.lang.classfile.instruction.LineNumber;
import java.lang.classfile.instruction.LoadInstruction;
import java.lang.classfile.instruction.LookupSwitchInstruction;
import java.lang.classfile.instruction.MonitorInstruction;
import java.lang.classfile.instruction.NewMultiArrayInstruction;
import java.lang.classfile.instruction.NewObjectInstruction;
import java.lang.classfile.instruction.NewPrimitiveArrayInstruction;
import java.lang.classfile.instruction.NewReferenceArrayInstruction;
import java.lang.classfile.instruction.NopInstruction;
import java.lang.classfile.instruction.OperatorInstruction;
import java.lang.classfile.instruction.ReturnInstruction;
import java.lang.classfile.instruction.StackInstruction;
import java.lang.classfile.instruction.StoreInstruction;
import java.lang.classfile.instruction.SwitchCase;
import java.lang.classfile.instruction.TableSwitchInstruction;
import java.lang.classfile.instruction.ThrowInstruction;
import java.lang.classfile.instruction.TypeCheckInstruction;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.DirectMethodHandleDesc;
import java.lang.constant.DynamicCallSiteDesc;
import java.lang.constant.MethodHandleDesc;
import java.lang.constant.MethodTypeDesc;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Verifies via JDK 25 {@link ClassFile} intraprocedural CFG and stack/local dataflow abstract
 * interpretation that no active production class in {@code questdb/core}:
 * <ul>
 *     <li>passes a dynamic or non-ASCII {@link CharSequence} (or {@link CharSequence} subtype)
 *     to {@link LogRecord#$(CharSequence)} on {@link LogRecord} or any discovered subtype or
 *     covariant override,</li>
 *     <li>passes an untrusted {@link Utf8Sequence} or {@link DirectUtf8Sequence} (anything other
 *     than {@link io.questdb.std.str.Path}, {@link io.questdb.std.str.LPSZ},
 *     {@link io.questdb.std.str.Utf8String}, {@link io.questdb.log.LogRecordUtf8Sink},
 *     or {@link io.questdb.log.HeapLogRecordUtf8Sink}) to {@link LogRecord#$(Utf8Sequence)} or
 *     {@link LogRecord#$(DirectUtf8Sequence)}, or passes a method reference / {@code MethodHandle}
 *     to those overloads,</li>
 *     <li>invokes ASCII-truncating {@link Utf8Sink}/{@link CharSink} helpers
 *     ({@code putAscii}, {@code putAsciiQuoted}, {@code fillAscii}) or raw-byte/raw-UTF-8 methods
 *     ({@code put(byte)}, {@code putAny(byte)}, {@code put(Utf8Sequence)}, {@code putNonAscii(long, long)})
 *     on a {@link LogRecord} directly, via an intraprocedural upcast to
 *     {@link Utf8Sink}/{@link CharSink}/{@link Object}, via a fluent {@link Utf8Sink}/{@link CharSink}
 *     chain, via a {@code LogRecord[]} array, or via a method reference, lambda, or
 *     {@code MethodHandle} constant,</li>
 *     <li>invokes or references {@code putAscii}/{@code putAsciiQuoted}/{@code fillAscii} with a
 *     dynamic or non-ASCII argument on an internal sink inside a {@link LogRecord} implementation
 *     (other than {@code AsyncLogRecord.$(CharSequence)} itself), or</li>
 *     <li>allocates a temporary {@link String} via primitive formatting ({@code Integer.toHexString},
 *     {@code Long.toHexString}, {@code Integer.toString}, {@code String.valueOf}, {@code String.format},
 *     etc.) or inline string concatenation ({@code makeConcatWithConstants}, {@code StringBuilder.toString})
 *     and passes it to {@link LogRecord#$safe}, {@link LogRecord#$(Object)}, or
 *     {@link LogRecord#put(CharSequence)}.</li>
 * </ul>
 * <p>
 * {@link LogRecord#$(CharSequence)} truncates every UTF-16 {@code char} to its low byte without
 * UTF-8 encoding. Passing a non-ASCII value silently corrupts logs in production and throws
 * {@link io.questdb.log.LogError} under test paranoia mode whenever a low byte is {@code >= 0x80}.
 * Dynamic {@link CharSequence} values and non-ASCII literals must use
 * {@link LogRecord#$safe(CharSequence)} instead.
 * <p>
 * The scanner skips classes under {@code io/questdb/legacy/} because the legacy planner takes no
 * fixes (see {@code io/questdb/legacy/package-info.java}).
 */
public class LogRecordUtf8SafetyTest {
    private static final Set<String> ALLOC_PRIMITIVE_STRING_METHODS = Set.of(
            "toBinaryString",
            "toHexString",
            "toOctalString",
            "toString",
            "toUnsignedString"
    );
    private static final Set<String> ALLOC_PRIMITIVE_STRING_OWNERS = Set.of(
            "java/lang/Boolean",
            "java/lang/Byte",
            "java/lang/Character",
            "java/lang/Double",
            "java/lang/Float",
            "java/lang/Integer",
            "java/lang/Long",
            "java/lang/Short"
    );
    private static final Set<String> ALLOC_STRING_METHODS = Set.of(
            "format",
            "valueOf"
    );
    private static final String ASYNC_LOG_RECORD = "io/questdb/log/AsyncLogRecord";
    private static final Set<ClassDesc> BASE_CHAR_SEQ_DESCS = Set.of(
            ClassDesc.of("java.lang.CharSequence"),
            ClassDesc.of("java.lang.String"),
            ClassDesc.of("java.lang.StringBuffer"),
            ClassDesc.of("java.lang.StringBuilder"),
            ClassDesc.of("java.nio.CharBuffer")
    );
    private static final String CHAR_SEQ_ROOT = "java/lang/CharSequence";
    private static final Set<ClassDesc> CHAR_SEQ_SUPER_DESCS = Set.of(
            ClassDesc.of("java.lang.CharSequence"),
            ClassDesc.of("java.lang.Object"),
            ClassDesc.of("java.lang.String")
    );
    private static final ClassFile CLASS_FILE = ClassFile.of(ClassFile.DebugElementsOption.DROP_DEBUG);
    private static final String LEGACY_PACKAGE_PREFIX = "io/questdb/legacy/";
    private static final String LOG_RECORD_ROOT = "io/questdb/log/LogRecord";
    private static final Set<String> RAW_BYTE_METHODS = Set.of(
            "put",
            "putAny"
    );
    private static final Set<String> SINK_ASCII_METHODS = Set.of(
            "fillAscii",
            "putAscii",
            "putAsciiQuoted"
    );
    private static final Set<ClassDesc> SINK_SUPER_DESCS = Set.of(
            ClassDesc.of("io.questdb.std.str.CharSink"),
            ClassDesc.of("io.questdb.std.str.Utf8Sink")
    );
    private static final Set<String> TRUSTED_UTF8_ROOTS = Set.of(
            "io/questdb/log/HeapLogRecordUtf8Sink",
            "io/questdb/log/LogRecordUtf8Sink",
            "io/questdb/std/str/LPSZ",
            "io/questdb/std/str/Path",
            "io/questdb/std/str/Utf8String"
    );
    private static final String UTF8_SEQ_ROOT = "io/questdb/std/str/Utf8Sequence";
    private static final Set<ClassDesc> UTF8_SEQ_SUPER_DESCS = Set.of(
            ClassDesc.of("io.questdb.std.str.DirectUtf8Sequence"),
            ClassDesc.of("io.questdb.std.str.Utf8Sequence"),
            ClassDesc.of("java.lang.Object")
    );

    // Abstract value domain for operand stack slots and local variable slots.
    private static final byte VAL_UNDEF = 0;
    private static final byte VAL_NULL = 1;
    private static final byte VAL_ASCII_CONST = 2;
    private static final byte VAL_ASCII_CHAR_CONST = 3;
    private static final byte VAL_NON_ASCII_CONST = 4;
    private static final byte VAL_DELEGATED_PARAM = 5;
    private static final byte VAL_DELEGATED_UTF8_PARAM = 6;
    private static final byte VAL_TRUSTED_UTF8 = 7;
    private static final byte VAL_TRUSTED_UTF8_ARRAY = 8;
    private static final byte VAL_ALLOC_STRING = 9;
    private static final byte VAL_INLINE_CONCAT_STRING = 10;
    private static final byte VAL_LOG_RECORD = 11;
    private static final byte VAL_LOG_RECORD_ARRAY = 12;
    private static final byte VAL_OTHER = 13;
    private static final byte VAL_TOP = 14;

    @Test
    public void testAllowsSafeAndAsciiConstantCalls() throws Exception {
        final List<String> violations = scanFixtureClasses(
                List.of(ValidFixtures.class, ValidLoggingRecord.class, ValidDelegatingLogRecord.class, StubLogRecord.class),
                List.of(buildSyntheticFieldMethodHandleLdcFixture())
        );
        Assert.assertTrue("expected no violations for valid fixtures, got: " + violations, violations.isEmpty());
    }

    @Test
    public void testProductionClassesHaveNoUnsafeLogRecordCharSequenceCalls() throws Exception {
        final Path codeLocation = codeSourcePath(ServerMain.class);
        final Map<String, List<String>> subTypes = new HashMap<>(2048);
        final List<ClassModel> candidateModels = new ArrayList<>(1024);
        final int[] activeClassCount = new int[1];

        if (Files.isDirectory(codeLocation)) {
            loadClassHierarchyAndCandidates(codeLocation, subTypes, candidateModels, activeClassCount);
        } else {
            try (FileSystem jarFs = FileSystems.newFileSystem(codeLocation)) {
                for (Path root : jarFs.getRootDirectories()) {
                    loadClassHierarchyAndCandidates(root, subTypes, candidateModels, activeClassCount);
                }
            }
        }

        final TypeSets types = buildTypeSets(subTypes);
        Assert.assertTrue(
                "expected to discover LogRecord implementations, got: " + types.logRecordOwners,
                types.logRecordOwners.contains(ASYNC_LOG_RECORD)
                        && types.logRecordOwners.contains("io/questdb/log/NullLogRecord")
                        && types.logRecordOwners.contains("io/questdb/cairo/lv/LiveViewEventLogRecord")
        );

        final List<String> violations = new ArrayList<>();
        for (int i = 0, n = candidateModels.size(); i < n; i++) {
            scanClassModel(candidateModels.get(i), types, violations);
        }

        Assert.assertTrue(
                "expected to scan questdb/core production classes at " + codeLocation + ", scanned=" + activeClassCount[0],
                activeClassCount[0] > 1000
        );
        if (!violations.isEmpty()) {
            Assert.fail(
                    "Found " + violations.size()
                            + " unsafe or allocating LogRecord call(s) in questdb/core "
                            + "(use $safe(...) for dynamic CharSequence or untrusted Utf8Sequence values, "
                            + "and $hex(...)/$(primitive) instead of allocating String formatters):\n  "
                            + String.join("\n  ", violations)
            );
        }
    }

    @Test
    public void testRejectsDynamicAndNonAsciiCalls() throws Exception {
        final List<ClassModel> syntheticModels = List.of(
                buildSyntheticMethodHandleLdcFixture(),
                buildSyntheticInternalSinkMethodHandleFixture()
        );
        final List<String> violations = scanFixtureClasses(
                List.of(
                        InvalidFixtures.class,
                        CustomLogRecord.class,
                        InvalidDelegatingLogRecord.class,
                        InvalidInternalDollarLogRecord.class,
                        InvalidReassignDelegatingLogRecord.class,
                        InvalidNonAsciiDelegatingLogRecord.class,
                        StubLogRecord.class
                ),
                syntheticModels
        );

        final Map<String, List<String>> byKey = new HashMap<>();
        for (int i = 0, n = violations.size(); i < n; i++) {
            final String v = violations.get(i);
            final int bracket = v.indexOf(" [");
            Assert.assertTrue("malformed violation format: " + v, bracket > 0);
            final int slash = v.lastIndexOf('/', bracket);
            final int dot = v.indexOf('.', Math.max(0, slash));
            final int colon = v.indexOf(':', dot + 1);
            Assert.assertTrue("malformed violation format: " + v, dot > 0 && colon > dot && colon < bracket);

            String ownerSimple = v.substring(slash + 1, dot);
            final int dollar = ownerSimple.lastIndexOf('$');
            if (dollar >= 0) {
                ownerSimple = ownerSimple.substring(dollar + 1);
            }
            String methodName = v.substring(dot + 1, colon);
            if (methodName.startsWith("lambda$")) {
                final int secondDollar = methodName.indexOf('$', "lambda$".length());
                if (secondDollar > 0) {
                    methodName = methodName.substring("lambda$".length(), secondDollar);
                }
            }
            final String tag = v.substring(bracket + 1);
            byKey.computeIfAbsent(ownerSimple + "." + methodName, k -> new ArrayList<>()).add(tag);
        }

        final Map<String, ExpectedViolation> expected = new LinkedHashMap<>();
        // InvalidFixtures
        expected.put("InvalidFixtures.allocHexInObjectDollar", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.allocHexInPutCharSeqUpcast", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.allocHexInTernary", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.allocInlineConcatInSafe", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.allocInlineStringBuilderInSafe", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.allocIntegerToHexString", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.allocIntegerToString", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.allocLongToHexStringLocal", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.allocStringFormat", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.allocStringValueOf", new ExpectedViolation(1, "[allocating-log-arg="));
        expected.put("InvalidFixtures.arrayCheckcastPutAscii", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.arrayLoadPutAscii", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.charSeqSubtypeOverloadDynamic", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.checkcastObjectToLogRecordThenUpcast", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.covariantSubtypeDynamic", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.covariantSubtypeMethodRef", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.dynamicField", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.dynamicLocal", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.fillAscii", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.lambdaDynamic", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.localConstString", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.methodRefBound", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodRefDirectUtf8DollarBound", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodRefPutAsciiBound", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodRefPutAsciiBoundUpcast", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodRefPutAsciiUnbound", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodRefPutByteBound", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodRefPutNonAsciiBound", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodRefPutUtf8BoundUpcast", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodRefUnbound", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodRefUtf8DollarUnbound", new ExpectedViolation(1, "[method-ref="));
        expected.put("InvalidFixtures.methodReturn", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.nonAsciiBoundaryLiteral", new ExpectedViolation(1, "[non-ascii-literal]"));
        expected.put("InvalidFixtures.nonAsciiLiteral", new ExpectedViolation(1, "[non-ascii-literal]"));
        expected.put("InvalidFixtures.putAnyByte", new ExpectedViolation(1, "[unsafe-raw-byte-call="));
        expected.put("InvalidFixtures.putAsciiAfterFluentPut", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiChained", new ExpectedViolation(2, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiChar", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiCharArray", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiDynamic", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiInCatchBlock", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiQuoted", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiRange", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiUpcastCharSink", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiUpcastObject", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putAsciiUpcastUtf8Sink", new ExpectedViolation(1, "[unsafe-sink-call="));
        expected.put("InvalidFixtures.putByte", new ExpectedViolation(1, "[unsafe-raw-byte-call="));
        expected.put("InvalidFixtures.putNonAsciiOnLogRecord", new ExpectedViolation(1, "[unsafe-raw-utf8-call="));
        expected.put("InvalidFixtures.putNonAsciiUpcastUtf8Sink", new ExpectedViolation(1, "[unsafe-raw-utf8-call="));
        expected.put("InvalidFixtures.putUtf8OnLogRecord", new ExpectedViolation(1, "[unsafe-raw-utf8-call="));
        expected.put("InvalidFixtures.putUtf8UpcastUtf8Sink", new ExpectedViolation(1, "[unsafe-raw-utf8-call="));
        expected.put("InvalidFixtures.stringConcat", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.switchDynamicBranch", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.switchNonAsciiBranch", new ExpectedViolation(1, "[non-ascii-literal]"));
        expected.put("InvalidFixtures.ternaryDynamicBranch", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.ternaryNonAsciiBranch", new ExpectedViolation(1, "[non-ascii-literal]"));
        expected.put("InvalidFixtures.ternaryNullBranch", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidFixtures.ternaryTrustedAndUntrustedUtf8", new ExpectedViolation(1, "[unsafe-utf8-arg="));
        expected.put("InvalidFixtures.untrustedDirectUtf8Sequence", new ExpectedViolation(1, "[unsafe-utf8-arg="));
        expected.put("InvalidFixtures.untrustedDirectUtf8String", new ExpectedViolation(1, "[unsafe-utf8-arg="));
        expected.put("InvalidFixtures.untrustedUtf8Sequence", new ExpectedViolation(1, "[unsafe-utf8-arg="));
        expected.put("InvalidFixtures.untrustedUtf8StringSink", new ExpectedViolation(1, "[unsafe-utf8-arg="));

        // Delegating and internal-sink invalid LogRecord implementations
        expected.put("InvalidDelegatingLogRecord.$", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidDelegatingLogRecord.delegateFromNonDollarMethod", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidDelegatingLogRecord.delegateUtf8FromNonDollarMethod", new ExpectedViolation(1, "[unsafe-utf8-arg="));
        expected.put("InvalidDelegatingLogRecord.internalSinkDynamicChar", new ExpectedViolation(1, "[internal-sink-putAscii-char="));
        expected.put("InvalidDelegatingLogRecord.internalSinkDynamicCharArray", new ExpectedViolation(1, "[internal-sink-putAscii-array="));
        expected.put("InvalidDelegatingLogRecord.internalSinkDynamicCharSeq", new ExpectedViolation(1, "[internal-sink-putAscii="));
        expected.put("InvalidDelegatingLogRecord.internalSinkMethodRef", new ExpectedViolation(1, "[internal-sink-method-ref="));
        expected.put("InvalidDelegatingLogRecord.internalSinkNonAsciiCharBoundary", new ExpectedViolation(1, "[internal-sink-putAscii-char="));
        expected.put("InvalidDelegatingLogRecord.internalSinkNonAsciiCharLarge", new ExpectedViolation(1, "[internal-sink-putAscii-char="));
        expected.put("InvalidDelegatingLogRecord.internalSinkNonAsciiLiteral", new ExpectedViolation(1, "[internal-sink-putAscii="));
        expected.put("InvalidInternalDollarLogRecord.$", new ExpectedViolation(1, "[internal-sink-putAscii="));
        expected.put("InvalidReassignDelegatingLogRecord.$", new ExpectedViolation(1, "[dynamic-arg]"));
        expected.put("InvalidNonAsciiDelegatingLogRecord.$", new ExpectedViolation(1, "[non-ascii-literal]"));

        // Synthetic LDC MethodHandleEntry fixtures
        expected.put("SyntheticMethodHandleFixture.ldcDollarHandle", new ExpectedViolation(1, "[method-handle="));
        expected.put("SyntheticMethodHandleFixture.ldcPutAsciiHandle", new ExpectedViolation(1, "[method-handle="));
        expected.put("SyntheticMethodHandleFixture.ldcPutNonAsciiHandle", new ExpectedViolation(1, "[method-handle="));
        expected.put("SyntheticMethodHandleFixture.ldcUtf8DollarHandle", new ExpectedViolation(1, "[method-handle="));
        expected.put("SyntheticInternalSinkMhLogRecord.ldcInternalSinkPutAsciiHandle", new ExpectedViolation(1, "[internal-sink-method-handle="));

        int totalExpectedViolations = 0;
        for (Map.Entry<String, ExpectedViolation> entry : expected.entrySet()) {
            final String key = entry.getKey();
            final ExpectedViolation exp = entry.getValue();
            totalExpectedViolations += exp.count;
            final List<String> actualTags = byKey.get(key);
            Assert.assertNotNull("scanner must reject " + key + "; violations=" + violations, actualTags);
            Assert.assertEquals(
                    "unexpected violation count for " + key + "; tags=" + actualTags,
                    exp.count,
                    actualTags.size()
            );
            for (int i = 0, n = actualTags.size(); i < n; i++) {
                final String tag = actualTags.get(i);
                Assert.assertTrue(
                        "expected tag starting with " + exp.tagPrefix + " for " + key + ", got: " + tag,
                        tag.startsWith(exp.tagPrefix)
                );
            }
        }
        Assert.assertEquals(
                "unexpected total violation count; violations=" + violations,
                totalExpectedViolations,
                violations.size()
        );
    }

    private static void analyzeMethod(
            String className,
            MethodModel mm,
            CodeModel code,
            TypeSets types,
            List<String> violations
    ) {
        if (!hasCandidateInstruction(code)) {
            return;
        }

        final List<Instruction> insns = new ArrayList<>();
        int[] lines = new int[64];
        final Map<Label, Integer> labelToIdx = new HashMap<>();
        int currentLine = -1;

        for (CodeElement el : code) {
            if (el instanceof LineNumber ln) {
                currentLine = ln.line();
            } else if (el instanceof LabelTarget lt) {
                labelToIdx.put(lt.label(), insns.size());
            } else if (el instanceof Instruction insn) {
                final int idx = insns.size();
                if (idx == lines.length) {
                    lines = Arrays.copyOf(lines, lines.length << 1);
                }
                lines[idx] = currentLine;
                insns.add(insn);
            }
        }

        final int n = insns.size();
        if (n == 0) {
            return;
        }

        final CodeAttribute codeAttr = (CodeAttribute) code;
        final int maxLocals = Math.max(codeAttr.maxLocals(), 1);
        final int maxStack = Math.max(codeAttr.maxStack(), 1);

        final List<ExceptionCatch> rawHandlers = code.exceptionHandlers();
        final List<HandlerRange> handlers = rawHandlers.isEmpty() ? List.of() : new ArrayList<>(rawHandlers.size());
        for (int i = 0, hn = rawHandlers.size(); i < hn; i++) {
            final ExceptionCatch ec = rawHandlers.get(i);
            final Integer s = labelToIdx.get(ec.tryStart());
            final Integer e = labelToIdx.get(ec.tryEnd());
            final Integer h = labelToIdx.get(ec.handler());
            if (s != null && e != null && h != null && h < n) {
                handlers.add(new HandlerRange(s, e, h));
            }
        }

        final String methodName = mm.methodName().stringValue();
        final String methodDesc = mm.methodType().stringValue();
        final MethodTypeDesc mtd = mm.methodTypeSymbol();
        final boolean isStatic = (mm.flags().flagsMask() & ClassFile.ACC_STATIC) != 0;
        final boolean isLogRecordOwnerClass = types.logRecordOwners.contains(className);
        final boolean isLogRecordDollarImpl = isLogRecordOwnerClass
                && !isStatic
                && isLogRecordDollarCall(methodName, mtd, types);
        final boolean isLogRecordUtf8DollarImpl = isLogRecordOwnerClass
                && !isStatic
                && isLogRecordUtf8DollarCall(methodName, mtd, types);
        final boolean isLogRecordPutByteImpl = isLogRecordOwnerClass
                && !isStatic
                && isLogRecordPutByteCall(methodName, mtd);
        final boolean isLogRecordPutUtf8Impl = isLogRecordOwnerClass
                && !isStatic
                && isLogRecordPutUtf8Call(methodName, mtd, types);
        final boolean isLogRecordPutNonAsciiImpl = isLogRecordOwnerClass
                && !isStatic
                && isLogRecordPutNonAsciiCall(methodName, mtd);

        final Frame entry = new Frame(maxLocals, maxStack);
        int slot = 0;
        if (!isStatic) {
            entry.locals[slot++] = isLogRecordOwnerClass ? VAL_LOG_RECORD : VAL_OTHER;
        }
        for (int p = 0, pc = mtd.parameterCount(); p < pc; p++) {
            final ClassDesc pt = mtd.parameterType(p);
            final int sz = slotSize(pt);
            final byte v;
            if (isLogRecordDollarImpl && p == 0) {
                v = VAL_DELEGATED_PARAM;
            } else if (isLogRecordUtf8DollarImpl && p == 0) {
                v = VAL_DELEGATED_UTF8_PARAM;
            } else {
                v = valueForType(pt, types);
            }
            entry.locals[slot++] = v;
            if (sz == 2) {
                entry.locals[slot++] = VAL_TOP;
            }
        }

        final ObjList<Frame> inFrames = new ObjList<>(n);
        inFrames.setPos(n);
        inFrames.setQuick(0, entry);

        final IntRingQueue work = new IntRingQueue(Math.min(n, 64));
        final boolean[] isInQueue = new boolean[n];
        work.add(0);
        isInQueue[0] = true;

        final Frame scratch = new Frame(maxLocals, maxStack);

        while (!work.isEmpty()) {
            final int idx = work.poll();
            isInQueue[idx] = false;
            final Frame cur = inFrames.getQuick(idx);

            for (int hIdx = 0, hn = handlers.size(); hIdx < hn; hIdx++) {
                final HandlerRange h = handlers.get(hIdx);
                if (idx >= h.start && idx < h.end) {
                    enqueueCatch(h.target, cur.locals, maxLocals, maxStack, inFrames, work, isInQueue, className, methodName, methodDesc);
                }
            }

            final Instruction insn = insns.get(idx);
            if (insn instanceof DiscontinuedInstruction.JsrInstruction jsr) {
                // JVMS section 6.5.jsr pushes returnAddress only on entry to jsr.target(), not on fall-through.
                final Integer t = labelToIdx.get(jsr.target());
                if (t != null && t < n) {
                    scratch.copyFrom(cur);
                    scratch.push1(VAL_OTHER);
                    enqueue(t, scratch, inFrames, work, isInQueue, className, methodName, methodDesc);
                }
                if (idx + 1 < n) {
                    enqueue(idx + 1, cur, inFrames, work, isInQueue, className, methodName, methodDesc);
                }
                continue;
            }

            scratch.copyFrom(cur);
            final boolean hasFallThrough = hasFallThroughAfterStep(insn, scratch, types, className, methodName, lines[idx]);

            if (insn instanceof BranchInstruction br) {
                final Integer t = labelToIdx.get(br.target());
                if (t != null && t < n) {
                    enqueue(t, scratch, inFrames, work, isInQueue, className, methodName, methodDesc);
                }
            } else if (insn instanceof LookupSwitchInstruction sw) {
                enqueueSwitchTargets(sw.defaultTarget(), sw.cases(), labelToIdx, n, scratch, inFrames, work, isInQueue, className, methodName, methodDesc);
            } else if (insn instanceof TableSwitchInstruction sw) {
                enqueueSwitchTargets(sw.defaultTarget(), sw.cases(), labelToIdx, n, scratch, inFrames, work, isInQueue, className, methodName, methodDesc);
            }
            if (hasFallThrough && idx + 1 < n) {
                enqueue(idx + 1, scratch, inFrames, work, isInQueue, className, methodName, methodDesc);
            }
        }

        final boolean isAsyncDollarImpl = ASYNC_LOG_RECORD.equals(className)
                && !isStatic
                && isLogRecordDollarCall(methodName, mtd, types);

        for (int i = 0; i < n; i++) {
            final Frame f = inFrames.getQuick(i);
            if (f == null) {
                continue;
            }
            final Instruction insn = insns.get(i);

            if (insn instanceof ConstantInstruction.LoadConstantInstruction ldc
                    && ldc.constantEntry() instanceof MethodHandleEntry mhe) {
                final String rawDesc = mhe.reference().type().stringValue();
                if (!rawDesc.startsWith("(")) {
                    continue;
                }
                final String owner = mhe.reference().owner().asInternalName();
                final String targetName = mhe.reference().name().stringValue();
                final MethodTypeDesc targetType = MethodTypeDesc.ofDescriptor(rawDesc);
                if (isDirectUnsafeLogRecordTarget(
                        owner,
                        targetName,
                        targetType,
                        isLogRecordPutByteImpl,
                        isLogRecordPutUtf8Impl,
                        isLogRecordPutNonAsciiImpl,
                        types
                )) {
                    violations.add(className + "." + methodName + ":" + lines[i]
                            + " [method-handle=" + owner + "." + targetName + "]");
                } else if (isLogRecordOwnerClass && !isAsyncDollarImpl && SINK_ASCII_METHODS.contains(targetName)) {
                    violations.add(className + "." + methodName + ":" + lines[i]
                            + " [internal-sink-method-handle=" + owner + "." + targetName + "]");
                }
                continue;
            }

            if (insn instanceof InvokeDynamicInstruction indy) {
                final MethodTypeDesc csType = indy.typeSymbol();
                boolean hasBoundLogRecord = false;
                if (csType.parameterCount() > 0) {
                    int totalArgWords = 0;
                    for (int p = 0, pc = csType.parameterCount(); p < pc; p++) {
                        totalArgWords += slotSize(csType.parameterType(p));
                    }
                    final int firstArgIdx = f.sp - totalArgWords;
                    if (firstArgIdx >= 0 && f.stack[firstArgIdx] == VAL_LOG_RECORD) {
                        hasBoundLogRecord = true;
                    }
                }
                for (ConstantDesc arg : indy.bootstrapArgs()) {
                    if (arg instanceof DirectMethodHandleDesc dmhd) {
                        final String rawDesc = dmhd.lookupDescriptor();
                        if (!rawDesc.startsWith("(")) {
                            continue;
                        }
                        final ClassDesc ownerDesc = dmhd.owner();
                        final String owner = descriptorToInternalName(ownerDesc.descriptorString());
                        final String targetName = dmhd.methodName();
                        final MethodTypeDesc lookupType = MethodTypeDesc.ofDescriptor(rawDesc);
                        final boolean isDirect = isDirectUnsafeLogRecordTarget(
                                owner,
                                targetName,
                                lookupType,
                                isLogRecordPutByteImpl,
                                isLogRecordPutUtf8Impl,
                                isLogRecordPutNonAsciiImpl,
                                types
                        );
                        final boolean isInheritedUnsafeMethod = SINK_ASCII_METHODS.contains(targetName)
                                || (!isLogRecordPutByteImpl && isLogRecordPutByteCall(targetName, lookupType))
                                || (!isLogRecordPutUtf8Impl && isLogRecordPutUtf8Call(targetName, lookupType, types))
                                || (!isLogRecordPutNonAsciiImpl && isLogRecordPutNonAsciiCall(targetName, lookupType));
                        final boolean isInheritedSinkRef = SINK_SUPER_DESCS.contains(ownerDesc)
                                && isInheritedUnsafeMethod
                                && (hasLogRecordReceiver(indy, types.logRecordDescs) || hasBoundLogRecord);
                        if (isDirect || isInheritedSinkRef) {
                            violations.add(className + "." + methodName + ":" + lines[i]
                                    + " [method-ref=" + owner + "." + targetName + "]");
                        } else if (isLogRecordOwnerClass && !isAsyncDollarImpl && SINK_ASCII_METHODS.contains(targetName)) {
                            violations.add(className + "." + methodName + ":" + lines[i]
                                    + " [internal-sink-method-ref=" + owner + "." + targetName + "]");
                        }
                    }
                }
                continue;
            }

            if (!(insn instanceof InvokeInstruction inv)) {
                continue;
            }

            final String owner = inv.owner().asInternalName();
            final String targetName = inv.name().stringValue();
            final String targetDesc = inv.type().stringValue();
            final MethodTypeDesc invType = inv.typeSymbol();
            final boolean isInvStatic = inv.opcode() == Opcode.INVOKESTATIC;
            int argWords = 0;
            for (int p = 0, pc = invType.parameterCount(); p < pc; p++) {
                argWords += slotSize(invType.parameterType(p));
            }
            final byte receiverVal = isInvStatic ? VAL_OTHER : f.stack[f.sp - argWords - 1];

            if (SINK_ASCII_METHODS.contains(targetName)) {
                if (types.logRecordOwners.contains(owner) || receiverVal == VAL_LOG_RECORD) {
                    violations.add(className + "." + methodName + ":" + lines[i]
                            + " [unsafe-sink-call=" + owner + "." + targetName + targetDesc + "]");
                    continue;
                }
                if (isLogRecordOwnerClass && !isAsyncDollarImpl && invType.parameterCount() >= 1) {
                    final ClassDesc firstParam = invType.parameterType(0);
                    final byte firstArg = f.stack[f.sp - argWords];
                    if (types.charSeqDescs.contains(firstParam) && firstArg != VAL_ASCII_CONST) {
                        violations.add(className + "." + methodName + ":" + lines[i]
                                + " [internal-sink-putAscii=" + owner + "." + targetName + targetDesc + "]");
                    } else if (ConstantDescs.CD_char.equals(firstParam) && firstArg != VAL_ASCII_CHAR_CONST) {
                        violations.add(className + "." + methodName + ":" + lines[i]
                                + " [internal-sink-putAscii-char=" + owner + "." + targetName + targetDesc + "]");
                    } else if (firstParam.isArray() && ConstantDescs.CD_char.equals(firstParam.componentType())) {
                        violations.add(className + "." + methodName + ":" + lines[i]
                                + " [internal-sink-putAscii-array=" + owner + "." + targetName + targetDesc + "]");
                    }
                }
                continue;
            }

            if (!isLogRecordPutByteImpl
                    && isLogRecordPutByteCall(targetName, invType)
                    && (types.logRecordOwners.contains(owner) || receiverVal == VAL_LOG_RECORD)) {
                violations.add(className + "." + methodName + ":" + lines[i]
                        + " [unsafe-raw-byte-call=" + owner + "." + targetName + targetDesc + "]");
                continue;
            }

            if (((!isLogRecordPutUtf8Impl && isLogRecordPutUtf8Call(targetName, invType, types))
                    || (!isLogRecordPutNonAsciiImpl && isLogRecordPutNonAsciiCall(targetName, invType)))
                    && (types.logRecordOwners.contains(owner) || receiverVal == VAL_LOG_RECORD)) {
                violations.add(className + "." + methodName + ":" + lines[i]
                        + " [unsafe-raw-utf8-call=" + owner + "." + targetName + targetDesc + "]");
                continue;
            }

            if (types.logRecordOwners.contains(owner) && isLogRecordDollarCall(targetName, invType, types)) {
                final byte argVal = f.stack[f.sp - 1];
                if (argVal == VAL_ASCII_CONST || argVal == VAL_DELEGATED_PARAM) {
                    continue;
                }
                final String reason = (argVal == VAL_NON_ASCII_CONST) ? "non-ascii-literal" : "dynamic-arg";
                violations.add(className + "." + methodName + ":" + lines[i] + " [" + reason + "]");
                continue;
            }

            if (types.logRecordOwners.contains(owner) && isLogRecordUtf8DollarCall(targetName, invType, types)) {
                final byte argVal = f.stack[f.sp - 1];
                if (argVal == VAL_TRUSTED_UTF8 || argVal == VAL_DELEGATED_UTF8_PARAM) {
                    continue;
                }
                violations.add(className + "." + methodName + ":" + lines[i]
                        + " [unsafe-utf8-arg=" + owner + "." + targetName + targetDesc + "]");
                continue;
            }

            if ((types.logRecordOwners.contains(owner) || receiverVal == VAL_LOG_RECORD)
                    && isLogRecordCharSeqOrObjectArgCall(targetName, invType, types)) {
                final byte firstArg = f.stack[f.sp - argWords];
                if (firstArg == VAL_ALLOC_STRING || firstArg == VAL_INLINE_CONCAT_STRING) {
                    violations.add(className + "." + methodName + ":" + lines[i]
                            + " [allocating-log-arg=" + owner + "." + targetName + targetDesc + "]");
                }
            }
        }
    }

    private static ClassModel buildSyntheticFieldMethodHandleLdcFixture() {
        final ClassDesc fixtureClass = ClassDesc.of("io.questdb.test.log.SyntheticFieldMhFixture");
        final ClassDesc logDesc = ClassDesc.of("io.questdb.log.Log");
        final ClassDesc logRecordDesc = ClassDesc.of("io.questdb.log.LogRecord");
        final ClassDesc charSeqDesc = ClassDesc.of("java.lang.CharSequence");
        final ClassDesc mhDesc = ClassDesc.of("java.lang.invoke.MethodHandle");
        final ClassDesc objMethodsDesc = ClassDesc.of("java.lang.runtime.ObjectMethods");
        final DirectMethodHandleDesc fieldHandle = MethodHandleDesc.ofField(
                DirectMethodHandleDesc.Kind.GETTER,
                fixtureClass,
                "put",
                ConstantDescs.CD_int
        );
        final DirectMethodHandleDesc bootstrapMethod = MethodHandleDesc.ofMethod(
                DirectMethodHandleDesc.Kind.STATIC,
                objMethodsDesc,
                "bootstrap",
                MethodTypeDesc.of(
                        ConstantDescs.CD_Object,
                        ClassDesc.of("java.lang.invoke.MethodHandles$Lookup"),
                        ConstantDescs.CD_String,
                        ClassDesc.of("java.lang.invoke.TypeDescriptor"),
                        ConstantDescs.CD_Class,
                        ConstantDescs.CD_String,
                        mhDesc.arrayType()
                )
        );
        final DynamicCallSiteDesc indyWithFieldHandle = DynamicCallSiteDesc.of(
                bootstrapMethod,
                "toString",
                MethodTypeDesc.of(ConstantDescs.CD_String, fixtureClass),
                fixtureClass,
                "put",
                fieldHandle
        );
        final byte[] bytes = ClassFile.of().build(fixtureClass, cb -> {
            cb.withField("put", ConstantDescs.CD_int, ClassFile.ACC_PRIVATE);
            // Emit a valid LogRecord.$("ok") alongside both a field MethodHandle LDC and a field
            // DirectMethodHandleDesc invokedynamic in the same method so analyzeMethod executes
            // both non-method descriptor guards (and does not skip the class or method early).
            cb.withMethodBody(
                    "logAndFieldHandles",
                    MethodTypeDesc.of(mhDesc, fixtureClass, logDesc),
                    ClassFile.ACC_STATIC,
                    code -> {
                        code.lineNumber(10);
                        code.aload(1);
                        code.invokeinterface(logDesc, "info", MethodTypeDesc.of(logRecordDesc));
                        code.ldc("ok");
                        code.invokeinterface(logRecordDesc, "$", MethodTypeDesc.of(logRecordDesc, charSeqDesc));
                        code.invokeinterface(logRecordDesc, "$", MethodTypeDesc.of(ConstantDescs.CD_void));
                        code.aload(0);
                        code.invokedynamic(indyWithFieldHandle);
                        code.pop();
                        code.loadConstant(fieldHandle);
                        code.areturn();
                    }
            );
        });
        return CLASS_FILE.parse(bytes);
    }

    private static ClassModel buildSyntheticInternalSinkMethodHandleFixture() {
        final ClassDesc fixtureClass = ClassDesc.of("io.questdb.test.log.SyntheticInternalSinkMhLogRecord");
        final ClassDesc logRecordDesc = ClassDesc.of("io.questdb.log.LogRecord");
        final ClassDesc utf8SinkDesc = ClassDesc.of("io.questdb.std.str.Utf8Sink");
        final ClassDesc charSeqDesc = ClassDesc.of("java.lang.CharSequence");
        final ClassDesc mhDesc = ClassDesc.of("java.lang.invoke.MethodHandle");
        final MethodTypeDesc noArgReturnsMh = MethodTypeDesc.of(mhDesc);
        final DirectMethodHandleDesc sinkPutAsciiHandle = MethodHandleDesc.ofMethod(
                DirectMethodHandleDesc.Kind.INTERFACE_VIRTUAL,
                utf8SinkDesc,
                "putAscii",
                MethodTypeDesc.of(utf8SinkDesc, charSeqDesc)
        );
        final byte[] bytes = ClassFile.of().build(fixtureClass, cb -> {
            cb.withInterfaceSymbols(logRecordDesc);
            cb.withMethodBody("ldcInternalSinkPutAsciiHandle", noArgReturnsMh, ClassFile.ACC_STATIC, code -> {
                code.lineNumber(10);
                code.loadConstant(sinkPutAsciiHandle);
                code.areturn();
            });
        });
        return CLASS_FILE.parse(bytes);
    }

    private static ClassModel buildSyntheticMethodHandleLdcFixture() {
        final ClassDesc fixtureClass = ClassDesc.of("io.questdb.test.log.SyntheticMethodHandleFixture");
        final ClassDesc logRecordDesc = ClassDesc.of("io.questdb.log.LogRecord");
        final ClassDesc utf8SinkDesc = ClassDesc.of("io.questdb.std.str.Utf8Sink");
        final ClassDesc charSeqDesc = ClassDesc.of("java.lang.CharSequence");
        final ClassDesc mhDesc = ClassDesc.of("java.lang.invoke.MethodHandle");
        final MethodTypeDesc noArgReturnsMh = MethodTypeDesc.of(mhDesc);

        final ClassDesc utf8SeqDesc = ClassDesc.of("io.questdb.std.str.Utf8Sequence");
        final DirectMethodHandleDesc dollarHandle = MethodHandleDesc.ofMethod(
                DirectMethodHandleDesc.Kind.INTERFACE_VIRTUAL,
                logRecordDesc,
                "$",
                MethodTypeDesc.of(logRecordDesc, charSeqDesc)
        );
        final DirectMethodHandleDesc putAsciiHandle = MethodHandleDesc.ofMethod(
                DirectMethodHandleDesc.Kind.INTERFACE_VIRTUAL,
                logRecordDesc,
                "putAscii",
                MethodTypeDesc.of(utf8SinkDesc, charSeqDesc)
        );
        final DirectMethodHandleDesc utf8DollarHandle = MethodHandleDesc.ofMethod(
                DirectMethodHandleDesc.Kind.INTERFACE_VIRTUAL,
                logRecordDesc,
                "$",
                MethodTypeDesc.of(logRecordDesc, utf8SeqDesc)
        );
        final DirectMethodHandleDesc putNonAsciiHandle = MethodHandleDesc.ofMethod(
                DirectMethodHandleDesc.Kind.INTERFACE_VIRTUAL,
                logRecordDesc,
                "putNonAscii",
                MethodTypeDesc.of(utf8SinkDesc, ConstantDescs.CD_long, ConstantDescs.CD_long)
        );

        final byte[] bytes = ClassFile.of().build(fixtureClass, cb -> {
            cb.withMethodBody("ldcDollarHandle", noArgReturnsMh, ClassFile.ACC_STATIC, code -> {
                code.lineNumber(10);
                code.loadConstant(dollarHandle);
                code.areturn();
            });
            cb.withMethodBody("ldcPutAsciiHandle", noArgReturnsMh, ClassFile.ACC_STATIC, code -> {
                code.lineNumber(20);
                code.loadConstant(putAsciiHandle);
                code.areturn();
            });
            cb.withMethodBody("ldcUtf8DollarHandle", noArgReturnsMh, ClassFile.ACC_STATIC, code -> {
                code.lineNumber(30);
                code.loadConstant(utf8DollarHandle);
                code.areturn();
            });
            cb.withMethodBody("ldcPutNonAsciiHandle", noArgReturnsMh, ClassFile.ACC_STATIC, code -> {
                code.lineNumber(40);
                code.loadConstant(putNonAsciiHandle);
                code.areturn();
            });
        });
        return CLASS_FILE.parse(bytes);
    }

    private static TypeSets buildTypeSets(Map<String, List<String>> subTypes) {
        final Set<String> logRecordOwners = discoverSubtypes(subTypes, LOG_RECORD_ROOT);
        final Set<ClassDesc> logRecordDescs = new HashSet<>(logRecordOwners.size() * 2);
        for (String internal : logRecordOwners) {
            logRecordDescs.add(ClassDesc.ofInternalName(internal));
        }

        final Set<String> charSeqOwners = discoverSubtypes(subTypes, CHAR_SEQ_ROOT);
        final Set<ClassDesc> charSeqDescs = new HashSet<>(BASE_CHAR_SEQ_DESCS);
        for (String internal : charSeqOwners) {
            charSeqDescs.add(ClassDesc.ofInternalName(internal));
        }

        final Set<String> utf8SeqOwners = discoverSubtypes(subTypes, UTF8_SEQ_ROOT);
        final Set<ClassDesc> utf8SeqDescs = new HashSet<>(utf8SeqOwners.size() * 2);
        utf8SeqDescs.add(ClassDesc.of("io.questdb.std.str.Utf8Sequence"));
        utf8SeqDescs.add(ClassDesc.of("io.questdb.std.str.DirectUtf8Sequence"));
        utf8SeqDescs.add(ClassDesc.of("io.questdb.std.str.DirectUtf8String"));
        utf8SeqDescs.add(ClassDesc.of("io.questdb.std.str.Utf8String"));
        utf8SeqDescs.add(ClassDesc.of("io.questdb.std.str.Utf8StringSink"));
        utf8SeqDescs.add(ClassDesc.of("io.questdb.std.str.Path"));
        utf8SeqDescs.add(ClassDesc.of("io.questdb.std.str.LPSZ"));
        for (String internal : utf8SeqOwners) {
            utf8SeqDescs.add(ClassDesc.ofInternalName(internal));
        }

        final Set<ClassDesc> trustedUtf8Descs = new HashSet<>();
        for (String root : TRUSTED_UTF8_ROOTS) {
            for (String internal : discoverSubtypes(subTypes, root)) {
                trustedUtf8Descs.add(ClassDesc.ofInternalName(internal));
            }
        }
        return new TypeSets(logRecordOwners, logRecordDescs, charSeqDescs, utf8SeqDescs, trustedUtf8Descs);
    }

    private static Path codeSourcePath(Class<?> cls) throws URISyntaxException {
        final CodeSource cs = cls.getProtectionDomain().getCodeSource();
        Assert.assertNotNull("missing CodeSource for " + cls.getName(), cs);
        final URL location = cs.getLocation();
        Assert.assertNotNull("missing CodeSource location for " + cls.getName(), location);
        return Path.of(location.toURI());
    }

    private static String descriptorToInternalName(String descriptor) {
        if (descriptor.length() > 2
                && descriptor.charAt(0) == 'L'
                && descriptor.charAt(descriptor.length() - 1) == ';') {
            return descriptor.substring(1, descriptor.length() - 1);
        }
        return descriptor;
    }

    private static Set<String> discoverSubtypes(Map<String, List<String>> subTypes, String rootInternalName) {
        final Set<String> discovered = new HashSet<>();
        final Deque<String> queue = new ArrayDeque<>();
        discovered.add(rootInternalName);
        queue.add(rootInternalName);
        while (!queue.isEmpty()) {
            final String cur = queue.poll();
            final List<String> children = subTypes.get(cur);
            if (children != null) {
                for (int i = 0, n = children.size(); i < n; i++) {
                    final String child = children.get(i);
                    if (discovered.add(child)) {
                        queue.add(child);
                    }
                }
            }
        }
        return discovered;
    }

    private static void enqueue(
            int target,
            Frame frame,
            ObjList<Frame> inFrames,
            IntRingQueue work,
            boolean[] isInQueue,
            String className,
            String methodName,
            String methodDesc
    ) {
        final Frame existing = inFrames.getQuick(target);
        if (existing == null) {
            inFrames.setQuick(target, frame.copy());
            work.add(target);
            isInQueue[target] = true;
        } else if (existing.hasMergedChanges(frame, className, methodName, methodDesc, target) && !isInQueue[target]) {
            work.add(target);
            isInQueue[target] = true;
        }
    }

    private static void enqueueCatch(
            int target,
            byte[] tryLocals,
            int maxLocals,
            int maxStack,
            ObjList<Frame> inFrames,
            IntRingQueue work,
            boolean[] isInQueue,
            String className,
            String methodName,
            String methodDesc
    ) {
        final Frame existing = inFrames.getQuick(target);
        if (existing == null) {
            final Frame catchFrame = new Frame(maxLocals, maxStack);
            System.arraycopy(tryLocals, 0, catchFrame.locals, 0, maxLocals);
            catchFrame.push1(VAL_OTHER);
            inFrames.setQuick(target, catchFrame);
            work.add(target);
            isInQueue[target] = true;
        } else if (existing.hasMergedCatchLocals(tryLocals, className, methodName, methodDesc, target) && !isInQueue[target]) {
            work.add(target);
            isInQueue[target] = true;
        }
    }

    private static void enqueueSwitchTargets(
            Label defaultTarget,
            List<SwitchCase> cases,
            Map<Label, Integer> labelToIdx,
            int insnCount,
            Frame frame,
            ObjList<Frame> inFrames,
            IntRingQueue work,
            boolean[] isInQueue,
            String className,
            String methodName,
            String methodDesc
    ) {
        final Integer def = labelToIdx.get(defaultTarget);
        if (def != null && def < insnCount) {
            enqueue(def, frame, inFrames, work, isInQueue, className, methodName, methodDesc);
        }
        for (int i = 0, n = cases.size(); i < n; i++) {
            final Integer t = labelToIdx.get(cases.get(i).target());
            if (t != null && t < insnCount) {
                enqueue(t, frame, inFrames, work, isInQueue, className, methodName, methodDesc);
            }
        }
    }

    private static boolean hasCandidateConstantPoolEntry(ClassModel cm) {
        final ConstantPool cp = cm.constantPool();
        for (int i = 1, n = cp.size(); i < n; ) {
            final PoolEntry entry = cp.entryByIndex(i);
            if (entry instanceof NameAndTypeEntry nat) {
                final Utf8Entry name = nat.name();
                if (name.equalsString("putAscii")
                        || name.equalsString("putAsciiQuoted")
                        || name.equalsString("fillAscii")
                        || name.equalsString("putNonAscii")
                        || name.equalsString("$safe")) {
                    return true;
                }
                if (name.equalsString("$")) {
                    final String desc = nat.type().stringValue();
                    if (desc.startsWith("(L") && desc.indexOf(';') == desc.indexOf(')') - 1) {
                        return true;
                    }
                }
                if (name.equalsString("put") || name.equalsString("putAny")) {
                    final String desc = nat.type().stringValue();
                    if (desc.startsWith("(B)") || desc.startsWith("(L")) {
                        return true;
                    }
                }
            }
            i += entry.width();
        }
        return false;
    }

    private static boolean hasCandidateInstruction(CodeModel code) {
        for (CodeElement el : code) {
            if (el instanceof InvokeInstruction inv) {
                final String name = inv.name().stringValue();
                if (SINK_ASCII_METHODS.contains(name) || "putNonAscii".equals(name) || "$safe".equals(name)) {
                    return true;
                }
                if ("$".equals(name)) {
                    final String desc = inv.type().stringValue();
                    if (desc.startsWith("(L") && desc.indexOf(';') == desc.indexOf(')') - 1) {
                        return true;
                    }
                }
                if (RAW_BYTE_METHODS.contains(name)) {
                    final String desc = inv.type().stringValue();
                    if (desc.startsWith("(B)") || ("put".equals(name) && desc.startsWith("(L"))) {
                        return true;
                    }
                }
            } else if (el instanceof InvokeDynamicInstruction indy) {
                for (ConstantDesc arg : indy.bootstrapArgs()) {
                    if (arg instanceof DirectMethodHandleDesc dmhd && dmhd.lookupDescriptor().startsWith("(")) {
                        final String name = dmhd.methodName();
                        if (SINK_ASCII_METHODS.contains(name)
                                || "$".equals(name)
                                || RAW_BYTE_METHODS.contains(name)
                                || "putNonAscii".equals(name)) {
                            return true;
                        }
                    }
                }
            } else if (el instanceof ConstantInstruction.LoadConstantInstruction ldc
                    && ldc.constantEntry() instanceof MethodHandleEntry mhe
                    && mhe.reference().type().stringValue().startsWith("(")) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasFallThroughAfterStep(
            Instruction insn,
            Frame f,
            TypeSets types,
            String className,
            String methodName,
            int line
    ) {
        if (insn instanceof LoadInstruction ld) {
            if (ld.typeKind().slotSize() == 2) {
                f.push2(VAL_OTHER);
            } else {
                final byte v = f.locals[ld.slot()];
                f.push1(v == VAL_UNDEF ? VAL_OTHER : v);
            }
            return true;
        }
        if (insn instanceof StoreInstruction st) {
            if (st.typeKind().slotSize() == 2) {
                f.popN(2);
                f.locals[st.slot()] = VAL_OTHER;
                f.locals[st.slot() + 1] = VAL_TOP;
            } else {
                final byte v = f.pop1();
                // Storing into a local drops compile-time literal, delegated-param, and inline-concat
                // status (reused locals built via StringBuilder/concat are allowed when also used elsewhere),
                // while preserving LogRecord / trusted-UTF8 / null / primitive-allocating-String taint.
                f.locals[st.slot()] = (v == VAL_LOG_RECORD
                        || v == VAL_LOG_RECORD_ARRAY
                        || v == VAL_TRUSTED_UTF8
                        || v == VAL_TRUSTED_UTF8_ARRAY
                        || v == VAL_NULL
                        || v == VAL_ALLOC_STRING) ? v : VAL_OTHER;
            }
            return true;
        }
        if (insn instanceof ConstantInstruction ci) {
            if (ci instanceof ConstantInstruction.LoadConstantInstruction ldc) {
                if (ldc.constantEntry() instanceof StringEntry se) {
                    f.push1(isPureAscii(se.stringValue()) ? VAL_ASCII_CONST : VAL_NON_ASCII_CONST);
                } else if (ldc.constantEntry() instanceof IntegerEntry ie) {
                    final int iv = ie.intValue();
                    f.push1(iv >= 0 && iv < 128 ? VAL_ASCII_CHAR_CONST : VAL_OTHER);
                } else if (ldc.typeKind().slotSize() == 2) {
                    f.push2(VAL_OTHER);
                } else {
                    f.push1(VAL_OTHER);
                }
            } else if (ci instanceof ConstantInstruction.ArgumentConstantInstruction aci) {
                final int iv = aci.constantValue();
                f.push1(iv >= 0 && iv < 128 ? VAL_ASCII_CHAR_CONST : VAL_OTHER);
            } else if (ci instanceof ConstantInstruction.IntrinsicConstantInstruction ici) {
                if (ici.opcode() == Opcode.ACONST_NULL) {
                    f.push1(VAL_NULL);
                } else if (ici.typeKind().slotSize() == 2) {
                    f.push2(VAL_OTHER);
                } else if (ici.constantValue() instanceof Integer iv && iv >= 0 && iv < 128) {
                    f.push1(VAL_ASCII_CHAR_CONST);
                } else {
                    f.push1(VAL_OTHER);
                }
            } else if (ci.typeKind().slotSize() == 2) {
                f.push2(VAL_OTHER);
            } else {
                f.push1(VAL_OTHER);
            }
            return true;
        }
        if (insn instanceof StackInstruction si) {
            switch (si.opcode()) {
                case POP -> f.popN(1);
                case POP2 -> f.popN(2);
                case DUP -> f.push1(f.stack[f.sp - 1]);
                case DUP_X1 -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    f.push1(a);
                    f.push1(b);
                    f.push1(a);
                }
                case DUP_X2 -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    final byte c = f.pop1();
                    f.push1(a);
                    f.push1(c);
                    f.push1(b);
                    f.push1(a);
                }
                case DUP2 -> {
                    final byte a = f.stack[f.sp - 1];
                    final byte b = f.stack[f.sp - 2];
                    f.push1(b);
                    f.push1(a);
                }
                case DUP2_X1 -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    final byte c = f.pop1();
                    f.push1(b);
                    f.push1(a);
                    f.push1(c);
                    f.push1(b);
                    f.push1(a);
                }
                case DUP2_X2 -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    final byte c = f.pop1();
                    final byte d = f.pop1();
                    f.push1(b);
                    f.push1(a);
                    f.push1(d);
                    f.push1(c);
                    f.push1(b);
                    f.push1(a);
                }
                case SWAP -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    f.push1(a);
                    f.push1(b);
                }
                default -> throw new AssertionError(
                        "Unhandled stack opcode " + si.opcode() + " at " + className + "." + methodName + ":" + line
                );
            }
            return true;
        }
        if (insn instanceof ArrayLoadInstruction ali) {
            f.popN(1); // index
            final byte arr = f.pop1();
            if (ali.typeKind().slotSize() == 2) {
                f.push2(VAL_OTHER);
            } else if (arr == VAL_LOG_RECORD_ARRAY) {
                f.push1(VAL_LOG_RECORD);
            } else if (arr == VAL_TRUSTED_UTF8_ARRAY) {
                f.push1(VAL_TRUSTED_UTF8);
            } else {
                f.push1(VAL_OTHER);
            }
            return true;
        }
        if (insn instanceof ArrayStoreInstruction asi) {
            f.popN(asi.typeKind().slotSize() + 2);
            return true;
        }
        if (insn instanceof OperatorInstruction oi) {
            switch (oi.opcode()) {
                case ARRAYLENGTH, INEG, FNEG -> {
                    f.popN(1);
                    f.push1(VAL_OTHER);
                }
                case LNEG, DNEG -> {
                    f.popN(2);
                    f.push2(VAL_OTHER);
                }
                case IADD, ISUB, IMUL, IDIV, IREM, ISHL, ISHR, IUSHR, IAND, IOR, IXOR,
                        FADD, FSUB, FMUL, FDIV, FREM, FCMPL, FCMPG -> {
                    f.popN(2);
                    f.push1(VAL_OTHER);
                }
                case LADD, LSUB, LMUL, LDIV, LREM, LAND, LOR, LXOR,
                        DADD, DSUB, DMUL, DDIV, DREM -> {
                    f.popN(4);
                    f.push2(VAL_OTHER);
                }
                case LSHL, LSHR, LUSHR -> {
                    f.popN(3);
                    f.push2(VAL_OTHER);
                }
                case LCMP, DCMPL, DCMPG -> {
                    f.popN(4);
                    f.push1(VAL_OTHER);
                }
                default -> throw new AssertionError(
                        "Unhandled operator opcode " + oi.opcode() + " at " + className + "." + methodName + ":" + line
                );
            }
            return true;
        }
        if (insn instanceof ConvertInstruction cv) {
            f.popN(cv.fromType().slotSize());
            if (cv.toType().slotSize() == 2) {
                f.push2(VAL_OTHER);
            } else {
                f.push1(VAL_OTHER);
            }
            return true;
        }
        if (insn instanceof IncrementInstruction ii) {
            f.locals[ii.slot()] = VAL_OTHER;
            return true;
        }
        if (insn instanceof BranchInstruction br) {
            return switch (br.opcode()) {
                case GOTO, GOTO_W -> false;
                case IFEQ, IFNE, IFLT, IFGE, IFGT, IFLE, IFNULL, IFNONNULL -> {
                    f.popN(1);
                    yield true;
                }
                case IF_ICMPEQ, IF_ICMPNE, IF_ICMPLT, IF_ICMPGE, IF_ICMPGT, IF_ICMPLE, IF_ACMPEQ, IF_ACMPNE -> {
                    f.popN(2);
                    yield true;
                }
                default -> throw new AssertionError(
                        "Unhandled branch opcode " + br.opcode() + " at " + className + "." + methodName + ":" + line
                );
            };
        }
        if (insn instanceof LookupSwitchInstruction || insn instanceof TableSwitchInstruction) {
            f.popN(1);
            return false;
        }
        if (insn instanceof ReturnInstruction ri) {
            f.popN(ri.typeKind().slotSize());
            return false;
        }
        if (insn instanceof ThrowInstruction) {
            f.popN(1);
            return false;
        }
        if (insn instanceof FieldInstruction fi) {
            final ClassDesc ft = fi.typeSymbol();
            final int sz = slotSize(ft);
            switch (fi.opcode()) {
                case GETSTATIC -> {
                    if (sz == 2) {
                        f.push2(VAL_OTHER);
                    } else {
                        f.push1(valueForType(ft, types));
                    }
                }
                case PUTSTATIC -> f.popN(sz);
                case GETFIELD -> {
                    f.popN(1);
                    if (sz == 2) {
                        f.push2(VAL_OTHER);
                    } else {
                        f.push1(valueForType(ft, types));
                    }
                }
                case PUTFIELD -> f.popN(sz + 1);
                default -> throw new AssertionError(
                        "Unhandled field opcode " + fi.opcode() + " at " + className + "." + methodName + ":" + line
                );
            }
            return true;
        }
        if (insn instanceof InvokeInstruction inv) {
            final MethodTypeDesc mt = inv.typeSymbol();
            int argWords = 0;
            for (int p = 0, pc = mt.parameterCount(); p < pc; p++) {
                argWords += slotSize(mt.parameterType(p));
            }
            f.popN(argWords);
            final boolean isInvStatic = inv.opcode() == Opcode.INVOKESTATIC;
            final byte receiverVal = isInvStatic ? VAL_OTHER : f.pop1();
            final ClassDesc ret = mt.returnType();
            final int retSz = slotSize(ret);
            if (retSz == 2) {
                f.push2(VAL_OTHER);
            } else if (retSz == 1) {
                final byte rv;
                final String invOwner = inv.owner().asInternalName();
                final String invName = inv.name().stringValue();
                if (isAllocatingPrimitiveOrFormatCall(invOwner, invName, mt, isInvStatic)) {
                    rv = VAL_ALLOC_STRING;
                } else if (isInlineStringBuilderToString(invOwner, invName, mt, isInvStatic)) {
                    rv = VAL_INLINE_CONCAT_STRING;
                } else {
                    byte inferred = valueForType(ret, types);
                    if (inferred == VAL_OTHER && receiverVal == VAL_LOG_RECORD && SINK_SUPER_DESCS.contains(ret)) {
                        inferred = VAL_LOG_RECORD;
                    }
                    rv = inferred;
                }
                f.push1(rv);
            }
            return true;
        }
        if (insn instanceof InvokeDynamicInstruction indy) {
            final MethodTypeDesc mt = indy.typeSymbol();
            int argWords = 0;
            for (int p = 0, pc = mt.parameterCount(); p < pc; p++) {
                argWords += slotSize(mt.parameterType(p));
            }
            f.popN(argWords);
            final ClassDesc ret = mt.returnType();
            final int retSz = slotSize(ret);
            if (retSz == 2) {
                f.push2(VAL_OTHER);
            } else if (retSz == 1) {
                if ("makeConcatWithConstants".equals(indy.name().stringValue()) && ConstantDescs.CD_String.equals(ret)) {
                    f.push1(VAL_INLINE_CONCAT_STRING);
                } else {
                    f.push1(valueForType(ret, types));
                }
            }
            return true;
        }
        if (insn instanceof NewObjectInstruction noi) {
            f.push1(valueForType(noi.className().asSymbol(), types));
            return true;
        }
        if (insn instanceof NewPrimitiveArrayInstruction) {
            f.popN(1);
            f.push1(VAL_OTHER);
            return true;
        }
        if (insn instanceof NewReferenceArrayInstruction nra) {
            f.popN(1);
            final ClassDesc comp = nra.componentType().asSymbol();
            if (types.logRecordDescs.contains(comp)) {
                f.push1(VAL_LOG_RECORD_ARRAY);
            } else if (types.trustedUtf8Descs.contains(comp)) {
                f.push1(VAL_TRUSTED_UTF8_ARRAY);
            } else {
                f.push1(VAL_OTHER);
            }
            return true;
        }
        if (insn instanceof NewMultiArrayInstruction nma) {
            f.popN(nma.dimensions());
            f.push1(VAL_OTHER);
            return true;
        }
        if (insn instanceof TypeCheckInstruction tci) {
            final byte v = f.pop1();
            if (tci.opcode() == Opcode.CHECKCAST) {
                final ClassDesc targetDesc = tci.type().asSymbol();
                final byte targetVal = valueForType(targetDesc, types);
                if (targetVal != VAL_OTHER) {
                    f.push1(targetVal);
                } else if (v == VAL_LOG_RECORD
                        || v == VAL_LOG_RECORD_ARRAY
                        || v == VAL_ALLOC_STRING
                        || v == VAL_INLINE_CONCAT_STRING) {
                    f.push1(v);
                } else if ((v == VAL_TRUSTED_UTF8 || v == VAL_DELEGATED_UTF8_PARAM || v == VAL_NULL)
                        && UTF8_SEQ_SUPER_DESCS.contains(targetDesc)) {
                    f.push1(v);
                } else if ((v == VAL_ASCII_CONST || v == VAL_NON_ASCII_CONST || v == VAL_DELEGATED_PARAM)
                        && CHAR_SEQ_SUPER_DESCS.contains(targetDesc)) {
                    f.push1(v);
                } else {
                    f.push1(VAL_OTHER);
                }
            } else {
                f.push1(VAL_OTHER);
            }
            return true;
        }
        if (insn instanceof MonitorInstruction) {
            f.popN(1);
            return true;
        }
        if (insn instanceof NopInstruction) {
            return true;
        }
        if (insn instanceof DiscontinuedInstruction.RetInstruction) {
            return false;
        }
        throw new AssertionError("Unhandled instruction " + insn + " at " + className + "." + methodName + ":" + line);
    }

    private static boolean hasLogRecordReceiver(InvokeDynamicInstruction indy, Set<ClassDesc> logRecordDescs) {
        final MethodTypeDesc callSiteType = indy.typeSymbol();
        if (callSiteType.parameterCount() > 0 && logRecordDescs.contains(callSiteType.parameterType(0))) {
            return true;
        }
        for (ConstantDesc arg : indy.bootstrapArgs()) {
            if (arg instanceof MethodTypeDesc mtd
                    && mtd.parameterCount() > 0
                    && logRecordDescs.contains(mtd.parameterType(0))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isAllocatingPrimitiveOrFormatCall(
            String owner,
            String targetName,
            MethodTypeDesc mtd,
            boolean isStatic
    ) {
        if (!isStatic || !ConstantDescs.CD_String.equals(mtd.returnType())) {
            return false;
        }
        if (ALLOC_PRIMITIVE_STRING_OWNERS.contains(owner)) {
            return ALLOC_PRIMITIVE_STRING_METHODS.contains(targetName);
        }
        return "java/lang/String".equals(owner) && ALLOC_STRING_METHODS.contains(targetName);
    }

    private static boolean isInlineStringBuilderToString(
            String owner,
            String targetName,
            MethodTypeDesc mtd,
            boolean isStatic
    ) {
        return !isStatic
                && ConstantDescs.CD_String.equals(mtd.returnType())
                && ("java/lang/StringBuilder".equals(owner) || "java/lang/StringBuffer".equals(owner))
                && "toString".equals(targetName)
                && mtd.parameterCount() == 0;
    }

    private static boolean isDirectUnsafeLogRecordTarget(
            String owner,
            String targetName,
            MethodTypeDesc targetType,
            boolean isLogRecordPutByteImpl,
            boolean isLogRecordPutUtf8Impl,
            boolean isLogRecordPutNonAsciiImpl,
            TypeSets types
    ) {
        if (!types.logRecordOwners.contains(owner)) {
            return false;
        }
        return SINK_ASCII_METHODS.contains(targetName)
                || isLogRecordDollarCall(targetName, targetType, types)
                || isLogRecordUtf8DollarCall(targetName, targetType, types)
                || (!isLogRecordPutByteImpl && isLogRecordPutByteCall(targetName, targetType))
                || (!isLogRecordPutUtf8Impl && isLogRecordPutUtf8Call(targetName, targetType, types))
                || (!isLogRecordPutNonAsciiImpl && isLogRecordPutNonAsciiCall(targetName, targetType));
    }

    private static boolean isLogRecordCharSeqOrObjectArgCall(String methodName, MethodTypeDesc mtd, TypeSets types) {
        if (mtd.parameterCount() == 0) {
            return false;
        }
        final ClassDesc firstParam = mtd.parameterType(0);
        if ("$safe".equals(methodName)) {
            return types.charSeqDescs.contains(firstParam);
        }
        if ("$".equals(methodName)) {
            return mtd.parameterCount() == 1 && ConstantDescs.CD_Object.equals(firstParam);
        }
        if ("put".equals(methodName)) {
            return types.charSeqDescs.contains(firstParam);
        }
        return false;
    }

    private static boolean isLogRecordDollarCall(String methodName, MethodTypeDesc mtd, TypeSets types) {
        return "$".equals(methodName)
                && mtd.parameterCount() == 1
                && types.charSeqDescs.contains(mtd.parameterType(0))
                && types.logRecordDescs.contains(mtd.returnType());
    }

    private static boolean isLogRecordPutByteCall(String methodName, MethodTypeDesc mtd) {
        return RAW_BYTE_METHODS.contains(methodName)
                && mtd.parameterCount() == 1
                && ConstantDescs.CD_byte.equals(mtd.parameterType(0));
    }

    private static boolean isLogRecordPutNonAsciiCall(String methodName, MethodTypeDesc mtd) {
        return "putNonAscii".equals(methodName)
                && mtd.parameterCount() == 2
                && ConstantDescs.CD_long.equals(mtd.parameterType(0))
                && ConstantDescs.CD_long.equals(mtd.parameterType(1));
    }

    private static boolean isLogRecordPutUtf8Call(String methodName, MethodTypeDesc mtd, TypeSets types) {
        return "put".equals(methodName)
                && mtd.parameterCount() == 1
                && types.utf8SeqDescs.contains(mtd.parameterType(0));
    }

    private static boolean isLogRecordUtf8DollarCall(String methodName, MethodTypeDesc mtd, TypeSets types) {
        return "$".equals(methodName)
                && mtd.parameterCount() == 1
                && types.utf8SeqDescs.contains(mtd.parameterType(0))
                && types.logRecordDescs.contains(mtd.returnType());
    }

    private static boolean isPureAscii(String value) {
        for (int i = 0, n = value.length(); i < n; i++) {
            if (value.charAt(i) >= 128) {
                return false;
            }
        }
        return true;
    }

    private static byte join(byte a, byte b) {
        if (a == VAL_UNDEF) {
            return b;
        }
        if (b == VAL_UNDEF) {
            return a;
        }
        if (a == b) {
            return a;
        }
        if (a == VAL_LOG_RECORD || b == VAL_LOG_RECORD) {
            return VAL_LOG_RECORD;
        }
        if (a == VAL_LOG_RECORD_ARRAY || b == VAL_LOG_RECORD_ARRAY) {
            return VAL_LOG_RECORD_ARRAY;
        }
        if (a == VAL_ALLOC_STRING || b == VAL_ALLOC_STRING) {
            return VAL_ALLOC_STRING;
        }
        if (a == VAL_INLINE_CONCAT_STRING || b == VAL_INLINE_CONCAT_STRING) {
            return VAL_INLINE_CONCAT_STRING;
        }
        if (a == VAL_NON_ASCII_CONST || b == VAL_NON_ASCII_CONST) {
            return VAL_NON_ASCII_CONST;
        }
        if ((a == VAL_TRUSTED_UTF8 && b == VAL_NULL) || (a == VAL_NULL && b == VAL_TRUSTED_UTF8)) {
            return VAL_TRUSTED_UTF8;
        }
        return VAL_OTHER;
    }

    private static void loadClassHierarchyAndCandidates(
            Path root,
            Map<String, List<String>> subTypes,
            List<ClassModel> candidateModels,
            int[] activeClassCount
    ) throws IOException {
        try (Stream<Path> stream = Files.walk(root)) {
            final List<Path> classFiles = stream
                    .filter(p -> p.getFileName() != null && p.getFileName().toString().endsWith(".class"))
                    .sorted()
                    .toList();
            for (int i = 0, n = classFiles.size(); i < n; i++) {
                final ClassModel cm = CLASS_FILE.parse(Files.readAllBytes(classFiles.get(i)));
                recordHierarchy(cm, subTypes);
                final String className = cm.thisClass().asInternalName();
                if (className.startsWith(LEGACY_PACKAGE_PREFIX)) {
                    continue;
                }
                activeClassCount[0]++;
                if (hasCandidateConstantPoolEntry(cm)) {
                    candidateModels.add(cm);
                }
            }
        }
    }

    private static void recordHierarchy(ClassModel cm, Map<String, List<String>> subTypes) {
        final String name = cm.thisClass().asInternalName();
        cm.superclass().ifPresent(
                sc -> subTypes.computeIfAbsent(sc.asInternalName(), k -> new ArrayList<>()).add(name)
        );
        for (ClassEntry iface : cm.interfaces()) {
            subTypes.computeIfAbsent(iface.asInternalName(), k -> new ArrayList<>()).add(name);
        }
    }

    private static void scanClassModel(ClassModel cm, TypeSets types, List<String> violations) {
        final String className = cm.thisClass().asInternalName();
        for (MethodModel mm : cm.methods()) {
            final Optional<CodeModel> codeOpt = mm.code();
            if (codeOpt.isPresent()) {
                analyzeMethod(className, mm, codeOpt.get(), types, violations);
            }
        }
    }

    private static List<String> scanFixtureClasses(
            List<Class<?>> classes,
            List<ClassModel> syntheticModels
    ) throws IOException {
        final Map<String, List<String>> subTypes = new HashMap<>();
        final List<ClassModel> models = new ArrayList<>(classes.size() + syntheticModels.size());
        for (int i = 0, n = classes.size(); i < n; i++) {
            final Class<?> cls = classes.get(i);
            final String resource = cls.getName().replace('.', '/') + ".class";
            try (var in = cls.getClassLoader().getResourceAsStream(resource)) {
                Assert.assertNotNull("class bytecode resource not found: " + resource, in);
                final ClassModel cm = CLASS_FILE.parse(in.readAllBytes());
                recordHierarchy(cm, subTypes);
                models.add(cm);
            }
        }
        for (int i = 0, n = syntheticModels.size(); i < n; i++) {
            final ClassModel cm = syntheticModels.get(i);
            recordHierarchy(cm, subTypes);
            models.add(cm);
        }

        final TypeSets types = buildTypeSets(subTypes);
        final List<String> violations = new ArrayList<>();
        for (int i = 0, n = models.size(); i < n; i++) {
            final ClassModel cm = models.get(i);
            if (hasCandidateConstantPoolEntry(cm)) {
                scanClassModel(cm, types, violations);
            }
        }
        return violations;
    }

    private static int slotSize(ClassDesc desc) {
        return TypeKind.from(desc).slotSize();
    }

    private static byte valueForType(ClassDesc desc, TypeSets types) {
        if (desc.isClassOrInterface()) {
            if (types.logRecordDescs.contains(desc)) {
                return VAL_LOG_RECORD;
            }
            if (types.trustedUtf8Descs.contains(desc)) {
                return VAL_TRUSTED_UTF8;
            }
        } else if (desc.isArray()) {
            final ClassDesc comp = desc.componentType();
            if (comp.isClassOrInterface()) {
                if (types.logRecordDescs.contains(comp)) {
                    return VAL_LOG_RECORD_ARRAY;
                }
                if (types.trustedUtf8Descs.contains(comp)) {
                    return VAL_TRUSTED_UTF8_ARRAY;
                }
            }
        }
        return VAL_OTHER;
    }

    private interface CustomLogRecord extends LogRecord {
        @Override
        CustomLogRecord $(@Nullable CharSequence sequence);

        CustomLogRecord $(@Nullable String sequence);
    }

    private record ExpectedViolation(int count, String tagPrefix) {
    }

    private static final class Frame {
        final byte[] locals;
        final byte[] stack;
        int sp;

        Frame(int maxLocals, int maxStack) {
            this.locals = new byte[maxLocals];
            this.stack = new byte[maxStack];
        }

        Frame copy() {
            final Frame f = new Frame(locals.length, stack.length);
            f.copyFrom(this);
            return f;
        }

        void copyFrom(Frame src) {
            System.arraycopy(src.locals, 0, locals, 0, locals.length);
            System.arraycopy(src.stack, 0, stack, 0, src.sp);
            sp = src.sp;
        }

        boolean hasMergedCatchLocals(
                byte[] tryLocals,
                String className,
                String methodName,
                String methodDesc,
                int target
        ) {
            if (sp != 1) {
                throw new AssertionError(
                        "Catch handler stack height mismatch at " + className + "." + methodName + methodDesc
                                + "@" + target + ": " + sp + " vs 1"
                );
            }
            boolean isChanged = false;
            for (int i = 0; i < locals.length; i++) {
                final byte j = join(locals[i], tryLocals[i]);
                if (j != locals[i]) {
                    locals[i] = j;
                    isChanged = true;
                }
            }
            return isChanged;
        }

        boolean hasMergedChanges(
                Frame src,
                String className,
                String methodName,
                String methodDesc,
                int target
        ) {
            if (sp != src.sp) {
                throw new AssertionError(
                        "Stack height mismatch at " + className + "." + methodName + methodDesc
                                + "@" + target + ": " + sp + " vs " + src.sp
                );
            }
            boolean isChanged = false;
            for (int i = 0; i < locals.length; i++) {
                final byte j = join(locals[i], src.locals[i]);
                if (j != locals[i]) {
                    locals[i] = j;
                    isChanged = true;
                }
            }
            for (int i = 0; i < sp; i++) {
                final byte j = join(stack[i], src.stack[i]);
                if (j != stack[i]) {
                    stack[i] = j;
                    isChanged = true;
                }
            }
            return isChanged;
        }

        byte pop1() {
            return stack[--sp];
        }

        void popN(int count) {
            sp -= count;
        }

        void push1(byte v) {
            stack[sp++] = v;
        }

        void push2(byte v) {
            stack[sp++] = v;
            stack[sp++] = VAL_TOP;
        }
    }

    private record HandlerRange(int start, int end, int target) {
    }

    private static final class IntRingQueue {
        private int[] buf;
        private int head;
        private int size;

        IntRingQueue(int initialCapacity) {
            int cap = 16;
            while (cap < initialCapacity) {
                cap <<= 1;
            }
            this.buf = new int[cap];
        }

        void add(int value) {
            if (size == buf.length) {
                final int[] next = new int[buf.length << 1];
                final int tailLen = buf.length - head;
                System.arraycopy(buf, head, next, 0, tailLen);
                System.arraycopy(buf, 0, next, tailLen, head);
                buf = next;
                head = 0;
            }
            buf[(head + size) & (buf.length - 1)] = value;
            size++;
        }

        boolean isEmpty() {
            return size == 0;
        }

        int poll() {
            final int v = buf[head];
            head = (head + 1) & (buf.length - 1);
            size--;
            return v;
        }
    }

    @SuppressWarnings("unused")
    private static final class InvalidDelegatingLogRecord extends StubLogRecord {
        private final Utf8StringSink internalSink = new Utf8StringSink();

        InvalidDelegatingLogRecord(LogRecord delegate) {
            super(delegate);
        }

        @Override
        public LogRecord $(@Nullable CharSequence sequence) {
            // Passing a transformed value to delegate.$ violates direct-parameter forwarding.
            delegate.$(String.valueOf(sequence));
            return this;
        }

        void delegateFromNonDollarMethod(CharSequence value) {
            delegate.$(value);
        }

        void delegateUtf8FromNonDollarMethod(Utf8Sequence value) {
            delegate.$(value);
        }

        void internalSinkDynamicChar(char c) {
            internalSink.putAscii(c);
        }

        void internalSinkDynamicCharArray(char[] chars) {
            internalSink.putAscii(chars, 0, 1);
        }

        void internalSinkDynamicCharSeq(CharSequence value) {
            internalSink.putAscii(value);
        }

        Function<CharSequence, Utf8Sink> internalSinkMethodRef() {
            return internalSink::putAscii;
        }

        void internalSinkNonAsciiCharBoundary() {
            internalSink.putAscii('\u0080');
        }

        void internalSinkNonAsciiCharLarge() {
            internalSink.putAscii('\u8000');
        }

        void internalSinkNonAsciiLiteral() {
            internalSink.putAscii("t\u00e4ble");
        }
    }

    @SuppressWarnings("unused")
    private static final class InvalidFixtures {
        private String fieldValue;

        private String supply() {
            return "x";
        }

        void allocHexInObjectDollar(Log log, int value) {
            log.info().$((Object) Integer.toHexString(value)).$();
        }

        void allocHexInPutCharSeqUpcast(Log log, int value) {
            final Utf8Sink sink = log.info();
            sink.put(Integer.toHexString(value));
        }

        void allocHexInTernary(Log log, boolean isFlag, int value) {
            log.info().$safe(isFlag ? Integer.toHexString(value) : "0").$();
        }

        void allocInlineConcatInSafe(Log log, String value) {
            log.info().$safe("prefix=" + value).$();
        }

        void allocInlineStringBuilderInSafe(Log log, int value) {
            log.info().$safe(new StringBuilder().append(value).toString()).$();
        }

        void allocIntegerToHexString(Log log, int value) {
            log.info().$safe(Integer.toHexString(value & 0xFF)).$();
        }

        void allocIntegerToString(Log log, int value) {
            log.info().$safe(Integer.toString(value)).$();
        }

        void allocLongToHexStringLocal(Log log, long value) {
            final String hex = Long.toHexString(value);
            log.info().$safe(hex).$();
        }

        void allocStringFormat(Log log, int value) {
            log.info().$safe(String.format("%x", value)).$();
        }

        void allocStringValueOf(Log log, Object value) {
            log.info().$safe(String.valueOf(value)).$();
        }

        void arrayCheckcastPutAscii(Object obj, CharSequence value) {
            final Utf8Sink sink = ((LogRecord[]) obj)[0];
            sink.putAscii(value);
        }

        void arrayLoadPutAscii(Log log, CharSequence value) {
            final LogRecord[] records = new LogRecord[]{log.info()};
            final Utf8Sink sink = records[0];
            sink.putAscii(value);
        }

        void charSeqSubtypeOverloadDynamic(CustomLogRecord rec, String value) {
            rec.$(value).$();
        }

        void checkcastObjectToLogRecordThenUpcast(Object obj, CharSequence value) {
            final Utf8Sink sink = (LogRecord) obj;
            sink.putAscii(value);
        }

        void covariantSubtypeDynamic(CustomLogRecord rec, CharSequence value) {
            rec.$(value).$();
        }

        BiFunction<CustomLogRecord, CharSequence, CustomLogRecord> covariantSubtypeMethodRef() {
            return CustomLogRecord::$;
        }

        void dynamicField(Log log) {
            log.info().$(fieldValue).$();
        }

        void dynamicLocal(Log log, String value) {
            log.info().$(value).$();
        }

        void fillAscii(LogRecord rec, char ch) {
            rec.fillAscii(ch, 1);
        }

        Consumer<CharSequence> lambdaDynamic(Log log) {
            return s -> log.info().$(s).$();
        }

        void localConstString(Log log) {
            // Non-final local is not a JLS compile-time constant; javac emits astore/aload.
            String msg = "ascii";
            log.info().$(msg).$();
        }

        Function<CharSequence, LogRecord> methodRefBound(LogRecord rec) {
            return rec::$;
        }

        Function<DirectUtf8Sequence, LogRecord> methodRefDirectUtf8DollarBound(LogRecord rec) {
            return rec::$;
        }

        Function<CharSequence, Utf8Sink> methodRefPutAsciiBound(LogRecord rec) {
            return rec::putAscii;
        }

        Function<CharSequence, Utf8Sink> methodRefPutAsciiBoundUpcast(Log log) {
            final Utf8Sink sink = log.info();
            return sink::putAscii;
        }

        BiFunction<LogRecord, CharSequence, Utf8Sink> methodRefPutAsciiUnbound() {
            return LogRecord::putAscii;
        }

        Function<Byte, Utf8Sink> methodRefPutByteBound(LogRecord rec) {
            return rec::put;
        }

        BiConsumer<Long, Long> methodRefPutNonAsciiBound(LogRecord rec) {
            return rec::putNonAscii;
        }

        Function<Utf8Sequence, Utf8Sink> methodRefPutUtf8BoundUpcast(Log log) {
            final Utf8Sink sink = log.info();
            return sink::put;
        }

        BiFunction<LogRecord, CharSequence, LogRecord> methodRefUnbound() {
            return LogRecord::$;
        }

        BiFunction<LogRecord, Utf8Sequence, LogRecord> methodRefUtf8DollarUnbound() {
            return LogRecord::$;
        }

        void methodReturn(Log log) {
            log.info().$(supply()).$();
        }

        void nonAsciiBoundaryLiteral(Log log) {
            log.info().$("\u0080").$();
        }

        void nonAsciiLiteral(Log log) {
            log.info().$("t\u00e4ble").$();
        }

        void putAnyByte(LogRecord rec, byte b) {
            rec.putAny(b);
        }

        void putAsciiAfterFluentPut(Log log, CharSequence value) {
            final LogRecord rec = log.info();
            rec.put("prefix=").putAscii(value);
            rec.$();
        }

        void putAsciiChained(LogRecord rec, CharSequence value) {
            rec.putAscii("a").putAscii(value);
        }

        void putAsciiChar(LogRecord rec, char ch) {
            rec.putAscii(ch);
        }

        void putAsciiCharArray(LogRecord rec, char[] chars) {
            rec.putAscii(chars, 0, 1);
        }

        void putAsciiDynamic(LogRecord rec, CharSequence value) {
            rec.putAscii(value);
        }

        void putAsciiInCatchBlock(Log log, CharSequence value) {
            final Utf8Sink sink = log.info();
            try {
                supply();
            } catch (RuntimeException e) {
                sink.putAscii(value);
            }
        }

        void putAsciiQuoted(LogRecord rec, CharSequence value) {
            rec.putAsciiQuoted(value);
        }

        void putAsciiRange(LogRecord rec, CharSequence value) {
            rec.putAscii(value, 0, 1);
        }

        void putAsciiUpcastCharSink(Log log, CharSequence value) {
            final CharSink<?> sink = log.info();
            sink.putAscii(value);
        }

        void putAsciiUpcastObject(Log log, CharSequence value) {
            final Object obj = log.info();
            ((Utf8Sink) obj).putAscii(value);
        }

        void putAsciiUpcastUtf8Sink(Log log, CharSequence value) {
            final Utf8Sink sink = log.info();
            sink.putAscii(value);
        }

        void putByte(LogRecord rec, byte b) {
            rec.put(b);
        }

        void putNonAsciiOnLogRecord(LogRecord rec, long lo, long hi) {
            rec.putNonAscii(lo, hi);
        }

        void putNonAsciiUpcastUtf8Sink(Log log, long lo, long hi) {
            final Utf8Sink sink = log.info();
            sink.putNonAscii(lo, hi);
        }

        void putUtf8OnLogRecord(LogRecord rec, Utf8Sequence value) {
            rec.put(value);
        }

        void putUtf8UpcastUtf8Sink(Log log, Utf8Sequence value) {
            final Utf8Sink sink = log.info();
            sink.put(value);
        }

        void stringConcat(Log log, String value) {
            log.info().$("prefix=" + value).$();
        }

        void switchDynamicBranch(Log log, int kind, String value) {
            log.info().$(switch (kind) {
                case 0 -> "zero";
                default -> value;
            }).$();
        }

        void switchNonAsciiBranch(Log log, int kind) {
            log.info().$(switch (kind) {
                case 0 -> "zero";
                default -> "t\u00e4ble";
            }).$();
        }

        void ternaryDynamicBranch(Log log, boolean isFlag, String value) {
            log.info().$(isFlag ? value : "ascii").$();
        }

        void ternaryNonAsciiBranch(Log log, boolean isFlag) {
            log.info().$(isFlag ? "t\u00e4ble" : "ascii").$();
        }

        void ternaryNullBranch(Log log, boolean isFlag) {
            log.info().$(isFlag ? "ascii" : null).$();
        }

        void ternaryTrustedAndUntrustedUtf8(
                Log log,
                boolean isFlag,
                io.questdb.std.str.Path path,
                DirectUtf8Sequence untrusted
        ) {
            log.info().$(isFlag ? path : untrusted).$();
        }

        void untrustedDirectUtf8Sequence(Log log, DirectUtf8Sequence value) {
            log.info().$(value).$();
        }

        void untrustedDirectUtf8String(Log log, DirectUtf8String value) {
            log.info().$(value).$();
        }

        void untrustedUtf8Sequence(Log log, Utf8Sequence value) {
            log.info().$(value).$();
        }

        void untrustedUtf8StringSink(Log log, Utf8StringSink value) {
            log.info().$(value).$();
        }
    }

    @SuppressWarnings("unused")
    private static final class InvalidInternalDollarLogRecord extends StubLogRecord {
        private final Utf8StringSink internalSink = new Utf8StringSink();

        InvalidInternalDollarLogRecord(LogRecord delegate) {
            super(delegate);
        }

        @Override
        public LogRecord $(@Nullable CharSequence sequence) {
            // Only AsyncLogRecord.$(CharSequence) may write dynamic chars via internal sink.putAscii.
            internalSink.putAscii(sequence);
            return this;
        }
    }

    @SuppressWarnings("unused")
    private static final class InvalidNonAsciiDelegatingLogRecord extends StubLogRecord {
        InvalidNonAsciiDelegatingLogRecord(LogRecord delegate) {
            super(delegate);
        }

        @Override
        public LogRecord $(@Nullable CharSequence sequence) {
            delegate.$("t\u00e4ble");
            return this;
        }
    }

    @SuppressWarnings("unused")
    private static final class InvalidReassignDelegatingLogRecord extends StubLogRecord {
        InvalidReassignDelegatingLogRecord(LogRecord delegate) {
            super(delegate);
        }

        @Override
        public LogRecord $(@Nullable CharSequence sequence) {
            sequence = "ascii";
            delegate.$(sequence);
            return this;
        }
    }

    @SuppressWarnings("unused")
    private abstract static class StubLogRecord implements LogRecord {
        protected final LogRecord delegate;

        StubLogRecord(LogRecord delegate) {
            this.delegate = delegate;
        }

        @Override
        public void $() {
            delegate.$();
        }

        @Override
        public LogRecord $(@Nullable Utf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable DirectUtf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $(int x) {
            return this;
        }

        @Override
        public LogRecord $(double x) {
            return this;
        }

        @Override
        public LogRecord $(long l) {
            return this;
        }

        @Override
        public LogRecord $(boolean x) {
            return this;
        }

        @Override
        public LogRecord $(char c) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable Throwable e) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable File x) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable Object x) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable Sinkable x) {
            return this;
        }

        @Override
        public LogRecord $256(long a, long b, long c, long d) {
            return this;
        }

        @Override
        public LogRecord $hex(long value) {
            return this;
        }

        @Override
        public LogRecord $hexPadded(long value) {
            return this;
        }

        @Override
        public LogRecord $ip(long ip) {
            return this;
        }

        @Override
        public LogRecord $safe(@NotNull CharSequence sequence, int lo, int hi) {
            return this;
        }

        @Override
        public LogRecord $safe(@Nullable DirectUtf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $safe(@Nullable Utf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $safe(long lo, long hi) {
            return this;
        }

        @Override
        public LogRecord $safe(@Nullable CharSequence sequence) {
            return this;
        }

        @Override
        public LogRecord $size(long memoryBytes) {
            return this;
        }

        @Override
        public LogRecord $substr(int from, @Nullable DirectUtf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $ts(long x) {
            return this;
        }

        @Override
        public LogRecord $ts(TimestampDriver driver, long x) {
            return this;
        }

        @Override
        public LogRecord $uuid(long lo, long hi) {
            return this;
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public LogRecord microTime(long x) {
            return this;
        }

        @Override
        public Utf8Sink put(byte b) {
            delegate.put(b);
            return this;
        }

        @Override
        public LogRecord put(char c) {
            return this;
        }

        @Override
        public Utf8Sink put(@Nullable Utf8Sequence us) {
            return this;
        }

        @Override
        public Utf8Sink putNonAscii(long lo, long hi) {
            return this;
        }

        @Override
        public int[] ryuScratch() {
            return new int[1];
        }

        @Override
        public LogRecord ts() {
            return this;
        }
    }

    private record TypeSets(
            Set<String> logRecordOwners,
            Set<ClassDesc> logRecordDescs,
            Set<ClassDesc> charSeqDescs,
            Set<ClassDesc> utf8SeqDescs,
            Set<ClassDesc> trustedUtf8Descs
    ) {
    }

    @SuppressWarnings("unused")
    private static final class ValidDelegatingLogRecord extends StubLogRecord {
        private final Utf8StringSink internalSink = new Utf8StringSink();

        ValidDelegatingLogRecord(LogRecord delegate) {
            super(delegate);
        }

        @Override
        public LogRecord $(@Nullable CharSequence sequence) {
            if (sequence == null) {
                internalSink.putAscii("null").putAscii('\0').putAscii('\u007f');
            } else {
                internalSink.putAscii("ok").putAscii('!');
            }
            delegate.$(sequence);
            return this;
        }

        @Override
        public LogRecord $(@Nullable Utf8Sequence sequence) {
            delegate.$(sequence);
            return this;
        }

        @Override
        public LogRecord $(@Nullable DirectUtf8Sequence sequence) {
            delegate.$(sequence);
            return this;
        }

        @Override
        public Utf8Sink put(@Nullable Utf8Sequence us) {
            delegate.put(us);
            return this;
        }

        @Override
        public Utf8Sink putNonAscii(long lo, long hi) {
            delegate.putNonAscii(lo, hi);
            return this;
        }
    }

    @SuppressWarnings("unused")
    private static final class ValidFixtures {
        private static final String COMPILE_TIME_ASCII = "compile-time-ascii";

        void asciiConstant(Log log) {
            log.info().$("pure ascii\u007f").$(COMPILE_TIME_ASCII).$();
        }

        void asciiConstantThroughCheckcast(Log log) {
            // Narrowing cast from Object emits an explicit CHECKCAST java/lang/String on the ASCII constant.
            log.info().$((String) (Object) "casted").$();
        }

        void asciiNestedTernary(Log log, boolean isFirst, boolean isSecond) {
            log.info().$(isFirst ? "one" : (isSecond ? "two" : "three")).$();
        }

        void asciiSwitch(Log log, int kind) {
            log.info().$(switch (kind) {
                case 0 -> "zero";
                case 1 -> "one";
                default -> "other";
            }).$();
        }

        void asciiTernary(Log log, boolean isFlag) {
            log.info().$(isFlag ? "yes" : "no").$();
        }

        Function<CharSequence, Utf8Sink> nonLogRecordSinkBoundMethodRef(Utf8Sink sink) {
            return sink::putAscii;
        }

        void nonLogRecordSinkPutAscii(Utf8StringSink sink, CharSequence value) {
            sink.putAscii(value);
        }

        BiFunction<Utf8Sink, CharSequence, Utf8Sink> nonLogRecordSinkUnboundMethodRef() {
            return Utf8Sink::putAscii;
        }

        void reusedStringBuilderLocal(Log log, int value) {
            final String msg = new StringBuilder().append("banner=").append(value).toString();
            log.info().$safe(msg).$();
        }

        void safeDynamicAndNonAscii(Log log, CharSequence value) {
            log.info().$safe(value).$safe("t\u00e4ble").$();
        }

        void safeUntrustedUtf8(
                Log log,
                DirectUtf8Sequence direct,
                Utf8Sequence utf8,
                DirectUtf8String directStr,
                Utf8StringSink sink
        ) {
            log.info().$safe(direct).$safe(utf8).$safe(directStr).$safe(sink).$();
        }

        void trustedLogRecordSinks(Log log, LogRecordUtf8Sink directSink, HeapLogRecordUtf8Sink heapSink) {
            log.info().$((DirectUtf8Sequence) directSink).$(heapSink).$();
        }

        void trustedNullablePath(Log log, boolean isFlag, io.questdb.std.str.Path path) {
            io.questdb.std.str.Path maybePath = null;
            if (isFlag) {
                maybePath = path;
            }
            if (maybePath != null) {
                log.info().$(maybePath).$();
            }
        }

        void trustedPathAndLpsz(Log log, io.questdb.std.str.Path path, LPSZ lpsz) {
            log.info().$(path).$(lpsz).$();
        }

        void trustedUtf8StringAndArray(Log log, Utf8String utf8Str, Utf8String[] arr, ObjList<Utf8String> list) {
            final Utf8String fromList = list.getQuick(0);
            log.info().$(utf8Str).$(arr[0]).$(fromList).$();
        }

        void zeroGcHexAndPrimitives(Log log, int i, long l) {
            log.info().$hex(i & 0xFF).$hexPadded(l).$(i).$(l).$();
        }
    }

    @SuppressWarnings("unused")
    private record ValidLoggingRecord(int put) {
        void logOk(Log log) {
            log.info().$("ok").$();
        }
    }
}
