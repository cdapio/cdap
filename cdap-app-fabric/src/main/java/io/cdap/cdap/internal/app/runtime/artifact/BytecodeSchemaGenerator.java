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

import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.data.schema.UnsupportedTypeException;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.BoundType;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.ClassInfo;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.FieldInfo;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.GenericType;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.MethodInfo;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

/**
 * Generates CDAP {@link Schema} instances statically from bytecode via
 * {@link ArtifactBytecodeInspector}, matching
 * {@link io.cdap.cdap.internal.io.ReflectionSchemaGenerator} without loading or initializing any
 * user classes or enums.
 */
final class BytecodeSchemaGenerator {

  private static final String OBJECT_INTERNAL_NAME = "java/lang/Object";
  private static final String COLLECTION_INTERNAL_NAME = "java/util/Collection";
  private static final String MAP_INTERNAL_NAME = "java/util/Map";

  private static final Map<Character, Schema> PRIMITIVE_SCHEMAS;
  private static final Map<String, Schema> SIMPLE_CLASS_SCHEMAS;

  static {
    Map<Character, Schema> primitives = new HashMap<>();
    primitives.put('Z', Schema.of(Schema.Type.BOOLEAN));
    primitives.put('B', Schema.of(Schema.Type.INT));
    primitives.put('C', Schema.of(Schema.Type.INT));
    primitives.put('S', Schema.of(Schema.Type.INT));
    primitives.put('I', Schema.of(Schema.Type.INT));
    primitives.put('J', Schema.of(Schema.Type.LONG));
    primitives.put('F', Schema.of(Schema.Type.FLOAT));
    primitives.put('D', Schema.of(Schema.Type.DOUBLE));
    PRIMITIVE_SCHEMAS = Collections.unmodifiableMap(primitives);

    Map<String, Schema> simpleClasses = new HashMap<>();
    simpleClasses.put("java/lang/Boolean", Schema.of(Schema.Type.BOOLEAN));
    simpleClasses.put("java/lang/Byte", Schema.of(Schema.Type.INT));
    simpleClasses.put("java/lang/Character", Schema.of(Schema.Type.INT));
    simpleClasses.put("java/lang/Short", Schema.of(Schema.Type.INT));
    simpleClasses.put("java/lang/Integer", Schema.of(Schema.Type.INT));
    simpleClasses.put("java/lang/Long", Schema.of(Schema.Type.LONG));
    simpleClasses.put("java/lang/Float", Schema.of(Schema.Type.FLOAT));
    simpleClasses.put("java/lang/Double", Schema.of(Schema.Type.DOUBLE));
    simpleClasses.put("java/lang/String", Schema.of(Schema.Type.STRING));
    simpleClasses.put("java/nio/ByteBuffer", Schema.of(Schema.Type.BYTES));
    simpleClasses.put("java/lang/Object", Schema.of(Schema.Type.NULL));
    simpleClasses.put("java/net/URI", Schema.of(Schema.Type.STRING));
    simpleClasses.put("java/net/URL", Schema.of(Schema.Type.STRING));
    simpleClasses.put("java/util/UUID", Schema.of(Schema.Type.BYTES));
    SIMPLE_CLASS_SCHEMAS = Collections.unmodifiableMap(simpleClasses);
  }

  private final ArtifactBytecodeInspector inspector;
  private final boolean isNullableByDefault;

  BytecodeSchemaGenerator(ArtifactBytecodeInspector inspector, boolean isNullableByDefault) {
    this.inspector = inspector;
    this.isNullableByDefault = isNullableByDefault;
  }

  Schema generate(GenericType type, @Nullable ClassLoader fallbackClassLoader)
      throws UnsupportedTypeException, IOException {
    return doGenerate(type, fallbackClassLoader, Collections.emptySet(), true);
  }

  private Schema doGenerate(GenericType type, @Nullable ClassLoader fallbackClassLoader,
      Set<String> knownRecords, boolean acceptRecursion)
      throws UnsupportedTypeException, IOException {
    if (type instanceof GenericType.PrimitiveType) {
      Schema primitiveSchema = PRIMITIVE_SCHEMAS.get(
          ((GenericType.PrimitiveType) type).getDescriptor());
      if (primitiveSchema == null) {
        throw new UnsupportedTypeException("Type " + type + " is not supported.");
      }
      return primitiveSchema;
    }

    if (type instanceof GenericType.ArrayType) {
      GenericType componentType = ((GenericType.ArrayType) type).getComponentType();
      if (componentType == GenericType.PrimitiveType.BYTE) {
        return Schema.of(Schema.Type.BYTES);
      }
      Schema componentSchema = doGenerate(componentType, fallbackClassLoader, knownRecords,
          acceptRecursion);
      if (componentType instanceof GenericType.PrimitiveType) {
        return Schema.arrayOf(componentSchema);
      }
      return Schema.arrayOf(Schema.unionOf(componentSchema, Schema.of(Schema.Type.NULL)));
    }

    if (!(type instanceof GenericType.ClassType)) {
      throw new UnsupportedTypeException("Type " + type + " is not supported. "
          + "Only Class or ParameterizedType are supported.");
    }

    GenericType.ClassType classType = (GenericType.ClassType) type;
    String internalName = classType.getInternalName();

    if (SIMPLE_CLASS_SCHEMAS.containsKey(internalName)) {
      return SIMPLE_CLASS_SCHEMAS.get(internalName);
    }

    ClassLoader loader = classType.getOriginClassLoader() != null
        ? classType.getOriginClassLoader() : fallbackClassLoader;
    ClassInfo classInfo = inspector.resolveClassOrLinkageError(loader, internalName);

    if (classInfo.isEnum()) {
      return Schema.enumWith(classInfo.getEnumConstants());
    }

    if (inspector.isAssignableFrom(COLLECTION_INTERNAL_NAME, classInfo)) {
      if (classType.getTypeArguments().isEmpty()) {
        throw new UnsupportedTypeException("Only supports parameterized Collection type.");
      }
      GenericType componentType = classType.getTypeArguments().get(0);
      Schema componentSchema = doGenerate(componentType, loader, knownRecords, acceptRecursion);
      return Schema.arrayOf(Schema.unionOf(componentSchema, Schema.of(Schema.Type.NULL)));
    }

    if (inspector.isAssignableFrom(MAP_INTERNAL_NAME, classInfo)) {
      if (classType.getTypeArguments().size() < 2) {
        throw new UnsupportedTypeException("Only supports parameterized Map type.");
      }
      GenericType keyType = classType.getTypeArguments().get(0);
      GenericType valueType = classType.getTypeArguments().get(1);
      Schema valueSchema = doGenerate(valueType, loader, knownRecords, acceptRecursion);
      return Schema.mapOf(doGenerate(keyType, loader, knownRecords, acceptRecursion),
          Schema.unionOf(valueSchema, Schema.of(Schema.Type.NULL)));
    }

    String recordName = classInfo.getClassName();
    if (knownRecords.contains(recordName)) {
      if (acceptRecursion) {
        return Schema.recordOf(recordName);
      }
      throw new UnsupportedTypeException("Recursive type not supported for class " + recordName);
    }

    return generateRecord(classType, classInfo, knownRecords, acceptRecursion);
  }

  private Schema generateRecord(GenericType.ClassType classType, ClassInfo classInfo,
      Set<String> knownRecords, boolean acceptRecursion)
      throws UnsupportedTypeException, IOException {
    BoundType boundType = inspector.createBoundType(classType, classInfo.getDefiningClassLoader());
    String recordName = classInfo.getClassName();
    Map<String, GenericType> recordFieldTypes = classInfo.isInterface()
        ? collectByMethods(boundType, new TreeMap<>())
        : collectByFields(boundType, new TreeMap<>());

    List<Schema.Field> fields = new ArrayList<>();
    for (Map.Entry<String, GenericType> entry : recordFieldTypes.entrySet()) {
      Set<String> records = new HashSet<>(knownRecords);
      records.add(recordName);
      GenericType fieldType = entry.getValue();
      Schema fieldSchema = doGenerate(fieldType, classInfo.getDefiningClassLoader(),
          records, acceptRecursion);

      if (!(fieldType.getErasure() instanceof GenericType.PrimitiveType)) {
        boolean isNotNull = classInfo.hasNonnullAnnotation();
        boolean isNull = classInfo.hasNullableAnnotation();
        if ((isNullableByDefault && !isNotNull) || (!isNullableByDefault && isNull)) {
          fieldSchema = Schema.unionOf(fieldSchema, Schema.of(Schema.Type.NULL));
        }
      }
      fields.add(Schema.Field.of(entry.getKey(), fieldSchema));
    }

    return Schema.recordOf(recordName, Collections.unmodifiableList(fields));
  }

  private Map<String, GenericType> collectByFields(BoundType boundType,
      Map<String, GenericType> fieldTypes) throws IOException {
    for (BoundType current : inspector.getClassHierarchy(boundType)) {
      ClassInfo currentInfo = current.getClassInfo();
      if (OBJECT_INTERNAL_NAME.equals(currentInfo.getInternalName())) {
        continue;
      }
      for (FieldInfo field : currentInfo.getFields()) {
        if (field.isTransient() || field.isStatic() || field.isSynthetic()) {
          continue;
        }
        fieldTypes.put(field.getName(), inspector.resolveType(current, field.getType()));
      }
    }
    return fieldTypes;
  }

  private Map<String, GenericType> collectByMethods(BoundType interfaceBound,
      Map<String, GenericType> fieldTypes) throws IOException {
    Set<String> visited = new HashSet<>();
    Deque<BoundType> queue = new ArrayDeque<>();
    queue.add(interfaceBound);

    while (!queue.isEmpty()) {
      BoundType current = queue.remove();
      ClassInfo currentInfo = current.getClassInfo();
      if (OBJECT_INTERNAL_NAME.equals(currentInfo.getInternalName())
          || !visited.add(currentInfo.getInternalName())) {
        continue;
      }
      for (MethodInfo method : currentInfo.getGetterMethods()) {
        String methodName = method.getName();
        if (!(methodName.startsWith("get") || methodName.startsWith("is"))) {
          continue;
        }
        String fieldName = methodName.startsWith("get")
            ? methodName.substring("get".length()) : methodName.substring("is".length());
        if (fieldName.isEmpty()) {
          continue;
        }
        fieldName = String.format("%c%s", Character.toLowerCase(fieldName.charAt(0)),
            fieldName.substring(1));
        if (fieldTypes.containsKey(fieldName)) {
          continue;
        }
        fieldTypes.put(fieldName, inspector.resolveType(current, method.getReturnType()));
      }
      queue.addAll(inspector.getInterfaces(current));
    }
    return fieldTypes;
  }
}
