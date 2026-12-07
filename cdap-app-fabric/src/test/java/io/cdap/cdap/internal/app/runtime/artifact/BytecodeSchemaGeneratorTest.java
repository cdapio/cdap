/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.cdap.internal.app.runtime.artifact;

import io.cdap.cdap.api.Config;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.data.schema.UnsupportedTypeException;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.GenericType;
import io.cdap.cdap.internal.io.ReflectionSchemaGenerator;
import java.net.URI;
import java.net.URL;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests verifying that {@link BytecodeSchemaGenerator} produces identical schemas to
 * {@link ReflectionSchemaGenerator} without loading or initializing user classes or enums.
 */
public class BytecodeSchemaGeneratorTest {

  private static final AtomicBoolean CANARY_ENUM_INITIALIZED = new AtomicBoolean(false);

  /**
   * Enum used to verify {@link BytecodeSchemaGenerator} reads constants from bytecode without
   * triggering {@code <clinit>}.
   */
  public enum CanaryEnum {
    FIRST,
    SECOND,
    THIRD;

    static {
      CANARY_ENUM_INITIALIZED.set(true);
    }
  }

  /**
   * Regular enum for schema parity testing.
   */
  public enum SampleEnum {
    ONE,
    TWO
  }

  /**
   * Parent interface with getter methods.
   */
  public interface BaseInterface {
    String getBaseValue();

    boolean isEnabled();
  }

  /**
   * Sub-interface adding a getter method.
   */
  public interface ChildInterface extends BaseInterface {
    int getCount();
  }

  /**
   * Record class annotated with {@link Nullable} to test nullable field wrapping when
   * {@code isNullableByDefault = false}.
   */
  @Nullable
  public static class NullableAnnotatedRecord {
    private String maybeNull;
    private int primitiveInt;
  }

  /**
   * Recursive record class.
   */
  public static class RecursiveNode {
    private String label;
    private RecursiveNode next;
  }

  /**
   * Generic base record class.
   */
  public abstract static class GenericBaseRecord<T> extends Config {
    private T genericField;
    private List<T> genericList;
  }

  /**
   * Comprehensive config exercising all supported schema types.
   */
  public static class ComprehensiveConfig extends GenericBaseRecord<Long> {
    private boolean primBool;
    private byte primByte;
    private char primChar;
    private short primShort;
    private int primInt;
    private long primLong;
    private float primFloat;
    private double primDouble;

    private Boolean boxedBool;
    private Integer boxedInt;
    private String text;
    private byte[] rawBytes;
    private ByteBuffer buffer;
    private URI uri;
    private URL url;
    private UUID uuid;
    private Object obj;

    private int[] intArray;
    private String[] stringArray;
    private byte[][] nestedBytes;
    private int[][] nestedInts;

    private List<String> stringList;
    private Set<Integer> intSet;
    private Map<String, List<Double>> nestedMap;

    private SampleEnum sampleEnum;
    private RecursiveNode node;
    private ChildInterface iface;
    private NullableAnnotatedRecord nullableRecord;

    private transient String transientIgnored;
    private static String staticIgnored;
  }

  /**
   * Config referencing {@link CanaryEnum} to confirm no enum initialization happens.
   */
  public static class CanaryEnumConfig extends Config {
    private CanaryEnum status;
  }

  /**
   * Config with raw unparameterized {@link List} field.
   */
  public static class RawListConfig extends Config {
    @SuppressWarnings("rawtypes")
    private List rawList;
  }

  /**
   * Config with raw unparameterized {@link Map} field.
   */
  public static class RawMapConfig extends Config {
    @SuppressWarnings("rawtypes")
    private Map rawMap;
  }

  /**
   * Config with unresolved generic type parameter.
   */
  public static class UnresolvedGenericConfig<T> extends Config {
    private T unresolved;
  }

  @Test
  public void testParityWithReflectionSchemaGenerator() throws Exception {
    ReflectionSchemaGenerator reflectionGenerator = new ReflectionSchemaGenerator(false);
    BytecodeSchemaGenerator bytecodeGenerator =
        new BytecodeSchemaGenerator(new ArtifactBytecodeInspector(), false);

    Schema expected = reflectionGenerator.generate(ComprehensiveConfig.class);
    Schema actual = bytecodeGenerator.generate(
        GenericType.ClassType.raw(ComprehensiveConfig.class.getName().replace('.', '/')),
        ComprehensiveConfig.class.getClassLoader());
    Assert.assertEquals(expected, actual);
  }

  @Test
  public void testEnumSchemaWithoutInitializingEnum() throws Exception {
    BytecodeSchemaGenerator bytecodeGenerator =
        new BytecodeSchemaGenerator(new ArtifactBytecodeInspector(), false);

    Schema actual = bytecodeGenerator.generate(
        GenericType.ClassType.raw(CanaryEnumConfig.class.getName().replace('.', '/')),
        CanaryEnumConfig.class.getClassLoader());

    Schema expected = Schema.recordOf(
        CanaryEnumConfig.class.getName(),
        Schema.Field.of("status", Schema.enumWith("FIRST", "SECOND", "THIRD")));
    Assert.assertEquals(expected, actual);
    Assert.assertFalse("CanaryEnum.<clinit> must not be executed during schema generation",
        CANARY_ENUM_INITIALIZED.get());
  }

  @Test
  public void testUnsupportedTypesThrowUnsupportedTypeException() {
    BytecodeSchemaGenerator bytecodeGenerator =
        new BytecodeSchemaGenerator(new ArtifactBytecodeInspector(), false);

    Assert.assertThrows(UnsupportedTypeException.class, () -> bytecodeGenerator.generate(
        GenericType.ClassType.raw(RawListConfig.class.getName().replace('.', '/')),
        RawListConfig.class.getClassLoader()));
    Assert.assertThrows(UnsupportedTypeException.class, () -> bytecodeGenerator.generate(
        GenericType.ClassType.raw(RawMapConfig.class.getName().replace('.', '/')),
        RawMapConfig.class.getClassLoader()));
    Assert.assertThrows(UnsupportedTypeException.class, () -> bytecodeGenerator.generate(
        GenericType.ClassType.raw(UnresolvedGenericConfig.class.getName().replace('.', '/')),
        UnresolvedGenericConfig.class.getClassLoader()));
  }
}
