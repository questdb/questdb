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

package io.questdb.test.cairo.security;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassModel;
import java.lang.classfile.constantpool.InterfaceMethodRefEntry;
import java.lang.classfile.constantpool.MethodRefEntry;
import java.lang.classfile.constantpool.PoolEntry;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Guards {@link SecurityContext#isTableVisible(TableToken)} against new functions that would list
 * objects a principal may not see. Every function that may return a cursor must be classified as
 * one that filters what it discloses by visibility, one that discloses objects to admins only, or
 * one that exposes no database objects at all. A new cursor function fails this test until its
 * author decides which one it is.
 * <p>
 * The functions of the first two kinds evaluate against the security context of the caller, so
 * they must also declare {@link SqlExecutionRequirements#DISCLOSES_OBJECTS} or
 * {@link SqlExecutionRequirements#REQUIRES_ENTERPRISE_SECURITY_CONTEXT}, which restrict their use
 * in materialized and live views: those refresh detached from any caller, under a context that sees
 * every object.
 */
public class CursorFunctionVisibilityCoverageTest extends AbstractCairoTest {
    // discloses objects only to callers authorized as admins, others see nothing or only their own
    private static final Set<String> ADMIN_ONLY = Set.of(
            "io.questdb.griffin.engine.functions.activity.ExportActivityFunctionFactory",
            "io.questdb.griffin.engine.functions.activity.QueryActivityFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.FilesFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.GlobFilesFunctionFactory",
            "io.questdb.griffin.engine.functions.table.ReaderPoolFunctionFactory",
            "io.questdb.griffin.engine.functions.table.WriterPoolFunctionFactory"
    );
    private static final ClassFile CLASS_FILE = ClassFile.of();
    private static final String CURSOR_FUNCTION_INTERNAL_NAME = "io/questdb/griffin/engine/functions/CursorFunction";
    private static final String CURSOR_FUNCTION_RETURN_DESC = ")L" + CURSOR_FUNCTION_INTERNAL_NAME + ";";
    // exposes no database objects
    private static final Set<String> EXPOSES_NO_OBJECTS = Set.of(
            "io.questdb.griffin.engine.functions.catalogue.CheckpointStatusFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.ExportFilesFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.FunctionListFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.ImportFilesFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.InformationSchemaCharacterSetsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.InformationSchemaFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.KeyColumnUsageFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.KeywordsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgDatabaseFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgDescriptionFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgEnumFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgExtensionFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgGetKeywordsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgIndexFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgInheritsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgLocksFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgNamespaceFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgProcFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgRangeFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgRolesFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgShDescriptionFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgTypeFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgDatabaseFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgDescriptionFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgExtensionFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgGetKeywordsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgIndexFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgInheritsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgLocksFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgNamespaceFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgRolesFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgTypeFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.ReferentialConstraintsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.TableConstraintsFunctionFactory",
            "io.questdb.griffin.engine.functions.date.GenerateSeriesDoubleDefaultFunctionFactory",
            "io.questdb.griffin.engine.functions.date.GenerateSeriesDoubleFunctionFactory",
            "io.questdb.griffin.engine.functions.date.GenerateSeriesLongDefaultFunctionFactory",
            "io.questdb.griffin.engine.functions.date.GenerateSeriesLongFunctionFactory",
            "io.questdb.griffin.engine.functions.date.GenerateSeriesTimestampLongFunctionFactory",
            "io.questdb.griffin.engine.functions.date.GenerateSeriesTimestampStringFunctionFactory",
            "io.questdb.griffin.engine.functions.date.SleepFunctionFactory",
            "io.questdb.griffin.engine.functions.rnd.LongSequenceFunctionFactory",
            "io.questdb.griffin.engine.functions.table.MemoryMetricsFunctionFactory",
            "io.questdb.griffin.engine.functions.table.ParquetScanBinaryAsStringFunctionFactory",
            "io.questdb.griffin.engine.functions.table.ParquetScanFunctionFactory",
            "io.questdb.griffin.engine.functions.table.ReadCsvFunctionFactory",
            "io.questdb.griffin.engine.functions.table.ReadCsvWithDelimiterFunctionFactory",
            "io.questdb.griffin.engine.functions.table.ReadCsvWithHeaderFunctionFactory",
            "io.questdb.griffin.engine.functions.table.ReadCsvWithSchemaFunctionFactory",
            "io.questdb.griffin.engine.functions.table.ReadParquetBinaryAsStringFunctionFactory",
            "io.questdb.griffin.engine.functions.table.ReadParquetFunctionFactory",
            "io.questdb.griffin.engine.functions.table.TableWriterMetricsFunctionFactory",
            "io.questdb.griffin.engine.functions.test.TestFiberSleepFunctionFactory",
            "io.questdb.griffin.engine.functions.test.TestOwnerCountingFunctionFactory",
            "io.questdb.griffin.engine.functions.test.TestTableReferenceOutOfDateFunctionFactory"
    );
    // lists only the objects the caller may see, or resolves an object by name only when the caller may see it
    private static final Set<String> FILTERS_BY_VISIBILITY = Set.of(
            "io.questdb.griffin.engine.functions.catalogue.AllTablesFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.InformationSchemaColumnsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.InformationSchemaQuestDBColumnsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.InformationSchemaTablesFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.LiveViewsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.MatViewsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgAttrDefFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgAttributeFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PgClassFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgAttrDefFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgAttributeFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.PrefixedPgClassFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.TablesFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.ViewsFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.WalTableListFunctionFactory",
            "io.questdb.griffin.engine.functions.catalogue.WalTransactionsFunctionFactory",
            "io.questdb.griffin.engine.functions.table.TableColumnsFunctionFactory",
            "io.questdb.griffin.engine.functions.table.TablePartitionsFunctionFactory",
            "io.questdb.griffin.engine.functions.table.TableStorageFunctionFactory"
    );

    /**
     * Asserts that every registered function factory in the given package that may return a cursor
     * is classified exactly once, that the classification names no unregistered factory, and that
     * the factories disclosing objects by the caller's security context declare so.
     */
    public static void assertCursorFunctionsClassified(
            CairoEngine engine,
            String packagePrefix,
            Set<String> filtersByVisibility,
            Set<String> adminOnly,
            Set<String> exposesNoObjects
    ) {
        final Map<String, FunctionFactory> registered = new HashMap<>();
        engine.getFunctionFactoryCache().getFactories().forEach((name, descriptors) -> {
            for (int i = 0, n = descriptors.size(); i < n; i++) {
                final FunctionFactory factory = descriptors.getQuick(i).getFactory();
                if (factory.getClass().getName().startsWith(packagePrefix)) {
                    registered.putIfAbsent(factory.getClass().getName(), factory);
                }
            }
        });

        final Set<String> unclassified = new TreeSet<>();
        final Set<String> ambiguous = new TreeSet<>();
        for (Map.Entry<String, FunctionFactory> entry : registered.entrySet()) {
            final String factoryClass = entry.getKey();
            final int kinds = (filtersByVisibility.contains(factoryClass) ? 1 : 0)
                    + (adminOnly.contains(factoryClass) ? 1 : 0)
                    + (exposesNoObjects.contains(factoryClass) ? 1 : 0);
            if (kinds > 1) {
                ambiguous.add(factoryClass);
            } else if (kinds == 0 && mayReturnCursor(entry.getValue())) {
                unclassified.add(factoryClass);
            }
        }
        Assert.assertEquals(
                "cursor functions must be classified: do they filter by SecurityContext.isTableVisible(), "
                        + "disclose objects to admins only, or expose no database objects at all?",
                "[]",
                unclassified.toString()
        );
        Assert.assertEquals("classified more than once", "[]", ambiguous.toString());

        final Set<String> stale = new TreeSet<>();
        for (Set<String> kind : List.of(filtersByVisibility, adminOnly, exposesNoObjects)) {
            for (String factoryClass : kind) {
                if (!registered.containsKey(factoryClass)) {
                    stale.add(factoryClass);
                }
            }
        }
        Assert.assertEquals("classified, but not registered", "[]", stale.toString());

        final Set<String> undeclared = new TreeSet<>();
        for (Set<String> kind : List.of(filtersByVisibility, adminOnly)) {
            for (String factoryClass : kind) {
                final int requirements = registered.get(factoryClass).getExecutionRequirements();
                if ((requirements & (SqlExecutionRequirements.DISCLOSES_OBJECTS | SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT)) == 0) {
                    undeclared.add(factoryClass);
                }
            }
        }
        Assert.assertEquals(
                "functions that disclose objects by the caller's security context must declare DISCLOSES_OBJECTS or REQUIRES_ENTERPRISE_SECURITY_CONTEXT",
                "[]",
                undeclared.toString()
        );
    }

    @Test
    public void testEveryCursorFunctionIsClassified() {
        assertCursorFunctionsClassified(engine, "io.questdb.", FILTERS_BY_VISIBILITY, ADMIN_ONLY, EXPOSES_NO_OBJECTS);
    }

    @Test
    public void testMayReturnCursorDetectsCreationOnly() {
        // Cursor-consuming factories that merely reference CursorFunction (for example via
        // instanceof or a non-returning method call) must not look like cursor-producing factories.
        Assert.assertFalse(mayReturnCursor(new NonCursorFactory()));
        Assert.assertFalse(mayReturnCursor(new CursorConsumerReferencingCursorFunctionFactory()));

        // Factories that construct, subclass, obtain via a CursorFunction-returning method,
        // inherit, or declare isCursor() must be detected.
        Assert.assertTrue(mayReturnCursor(new DirectCursorFactory()));
        Assert.assertTrue(mayReturnCursor(new AnonymousCursorSubclassFactory()));
        Assert.assertTrue(mayReturnCursor(new NamedCursorSubclassFactory()));
        Assert.assertTrue(mayReturnCursor(new StaticMethodCursorFactory()));
        Assert.assertTrue(mayReturnCursor(new InterfaceMethodCursorFactory()));
        Assert.assertTrue(mayReturnCursor(new InheritedCursorFactory()));
        Assert.assertTrue(mayReturnCursor(new DeclaredIsCursorFactory()));
    }

    private static byte[] classBytes(String className) {
        final String resource = className.replace('.', '/') + ".class";
        try (InputStream in = CursorFunctionVisibilityCoverageTest.class.getClassLoader().getResourceAsStream(resource)) {
            return in != null ? in.readAllBytes() : null;
        } catch (IOException e) {
            throw new AssertionError(resource, e);
        }
    }

    // Functions return a cursor as a CursorFunction, which the factory, a superclass, or a nested
    // or anonymous class of either constructs, subclasses, or obtains from a method returning
    // CursorFunction. Parsing the class file structure avoids false positives when a
    // cursor-consuming factory references CursorFunction without producing one.
    private static boolean mayReturnCursor(FunctionFactory factory) {
        if (factory.isCursor()) {
            return true;
        }
        for (Class<?> c = factory.getClass(); c != null && c != Object.class; c = c.getSuperclass()) {
            if (producesCursorFunction(c)) {
                return true;
            }
        }
        return false;
    }

    private static boolean producesCursorFunction(Class<?> clazz) {
        final byte[] bytes = classBytes(clazz.getName());
        if (bytes != null && producesCursorFunction(clazz.getName(), bytes)) {
            return true;
        }
        for (Class<?> nested : clazz.getDeclaredClasses()) {
            if (producesCursorFunction(nested)) {
                return true;
            }
        }
        return false;
    }

    private static boolean producesCursorFunction(String className, byte[] bytes) {
        if (producesCursorFunction(bytes)) {
            return true;
        }
        // anonymous classes are numbered from 1, without gaps
        for (int i = 1; ; i++) {
            final String anonymousName = className + '$' + i;
            final byte[] anonymousBytes = classBytes(anonymousName);
            if (anonymousBytes == null) {
                return false;
            }
            if (producesCursorFunction(anonymousName, anonymousBytes)) {
                return true;
            }
        }
    }

    private static boolean producesCursorFunction(byte[] bytes) {
        final ClassModel model = CLASS_FILE.parse(bytes);
        if (model.superclass().isPresent()
                && CURSOR_FUNCTION_INTERNAL_NAME.equals(model.superclass().get().asInternalName())) {
            return true;
        }
        for (PoolEntry entry : model.constantPool()) {
            if (entry instanceof MethodRefEntry ref) {
                if (CURSOR_FUNCTION_INTERNAL_NAME.equals(ref.owner().asInternalName())
                        && ref.name().equalsString("<init>")) {
                    return true;
                }
                if (ref.type().stringValue().endsWith(CURSOR_FUNCTION_RETURN_DESC)) {
                    return true;
                }
            } else if (entry instanceof InterfaceMethodRefEntry ref
                    && ref.type().stringValue().endsWith(CURSOR_FUNCTION_RETURN_DESC)) {
                return true;
            }
        }
        return false;
    }

    private interface CursorProvider {
        CursorFunction create(RecordCursorFactory factory);
    }

    private static final class CursorFunctionSource {
        private static CursorFunction newFunction() {
            return new CursorFunction(null);
        }
    }

    private abstract static class AbstractStubFactory implements FunctionFactory {
        @Override
        public String getSignature() {
            return "stub()";
        }

        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            return null;
        }
    }

    private static final class AnonymousCursorSubclassFactory extends AbstractStubFactory {
        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            return new CursorFunction(null) {
                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }
            };
        }
    }

    private static final class CursorConsumerReferencingCursorFunctionFactory extends AbstractStubFactory {
        @SuppressWarnings("unused")
        private static boolean inspect(Function arg) {
            return arg instanceof CursorFunction cursorFunction && cursorFunction.getType() == ColumnType.CURSOR;
        }
    }

    private static final class DeclaredIsCursorFactory extends AbstractStubFactory {
        @Override
        public boolean isCursor() {
            return true;
        }
    }

    private static class DirectCursorFactory extends AbstractStubFactory {
        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            return new CursorFunction(null);
        }
    }

    private static final class InheritedCursorFactory extends DirectCursorFactory {
    }

    private static final class InterfaceMethodCursorFactory extends AbstractStubFactory {
        @SuppressWarnings("unused")
        private static Function create(CursorProvider provider) {
            return provider.create(null);
        }
    }

    private static final class NamedCursorSubclassFactory extends AbstractStubFactory {
        private static final class SubCursor extends CursorFunction {
            private SubCursor() {
                super(null);
            }
        }
    }

    private static final class NonCursorFactory extends AbstractStubFactory {
    }

    private static final class StaticMethodCursorFactory extends AbstractStubFactory {
        @Override
        public Function newInstance(
                int position,
                ObjList<Function> args,
                IntList argPositions,
                CairoConfiguration configuration,
                SqlExecutionContext sqlExecutionContext
        ) {
            return CursorFunctionSource.newFunction();
        }
    }
}
