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

import com.google.common.io.ByteStreams;
import io.cdap.cdap.api.annotation.Category;
import io.cdap.cdap.api.annotation.Description;
import io.cdap.cdap.api.annotation.Macro;
import io.cdap.cdap.api.annotation.Metadata;
import io.cdap.cdap.api.annotation.MetadataProperty;
import io.cdap.cdap.api.annotation.Name;
import io.cdap.cdap.api.annotation.Plugin;
import io.cdap.cdap.api.annotation.Requirements;
import io.cdap.cdap.api.artifact.CloseableClassLoader;
import io.cdap.cdap.common.lang.CombineClassLoader;
import io.cdap.cdap.common.lang.FilterClassLoader;
import io.cdap.cdap.common.lang.PackageFilterClassLoader;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.GenericSignatureFormatError;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.net.URL;
import java.net.URLClassLoader;
import java.net.URLConnection;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.objectweb.asm.AnnotationVisitor;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.FieldVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.signature.SignatureReader;
import org.objectweb.asm.signature.SignatureVisitor;

/**
 * Inspects Java classes, annotations, fields, generic signatures, and inheritance hierarchies
 * statically from bytecode using ASM so untrusted artifact classes are never loaded, defined, or
 * initialized in the JVM.
 */
final class ArtifactBytecodeInspector {

  private static final int CLASS_FILE_MAGIC = 0xCAFEBABE;
  private static final int RUNTIME_MAJOR_VERSION =
      (int) Double.parseDouble(System.getProperty("java.class.version"));

  private static final String OBJECT_INTERNAL_NAME = "java/lang/Object";
  private static final String ENUM_INTERNAL_NAME = "java/lang/Enum";

  private static final String PLUGIN_DESC = Type.getDescriptor(Plugin.class);
  private static final String NAME_DESC = Type.getDescriptor(Name.class);
  private static final String CATEGORY_DESC = Type.getDescriptor(Category.class);
  private static final String DESCRIPTION_DESC = Type.getDescriptor(Description.class);
  private static final String REQUIREMENTS_DESC = Type.getDescriptor(Requirements.class);
  private static final String METADATA_DESC = Type.getDescriptor(Metadata.class);
  private static final String METADATA_PROPERTY_DESC = Type.getDescriptor(MetadataProperty.class);
  private static final String MACRO_DESC = Type.getDescriptor(Macro.class);
  private static final String NULLABLE_DESC = Type.getDescriptor(Nullable.class);
  private static final String NONNULL_DESC = Type.getDescriptor(Nonnull.class);

  private static final SignatureVisitor NOOP_SIGNATURE_VISITOR =
      new SignatureVisitor(Opcodes.ASM7) {
      };

  private final Map<ClassCacheKey, ClassInfo> classCache = new HashMap<>();
  private final Set<ClassCacheKey> validatedHierarchies = new HashSet<>();

  /**
   * Reads a single class's bytecode metadata without resolving its superclass or interfaces.
   * Validates class file format and class file major version against the running JVM.
   */
  ClassInfo readSingleClass(@Nullable ClassLoader classLoader, String internalName)
      throws IOException, ClassNotFoundException {
    ResolvedClassSource source = findResourceWithDefiningLoader(classLoader, internalName);
    if (source == null) {
      throw new ClassNotFoundException(internalName.replace('/', '.'));
    }
    if (source.platformClassInfo != null) {
      return source.platformClassInfo;
    }
    if (internalName.startsWith("java/")) {
      throw new SecurityException("Prohibited package name: " + getPackageName(internalName));
    }

    ClassCacheKey key = new ClassCacheKey(source.definingClassLoader, internalName);
    ClassInfo cached = classCache.get(key);
    if (cached != null) {
      return cached;
    }

    byte[] bytecode = readBytes(source.resourceUrl);
    ClassInfo parsed = parseClassBytecode(bytecode, internalName, source.definingClassLoader);
    classCache.put(key, parsed);
    return parsed;
  }

  /**
   * Reads a class and recursively validates its superclass and implemented interface hierarchy,
   * matching JVM class resolution semantics without loading or initializing any user class.
   */
  ClassInfo resolveClass(@Nullable ClassLoader classLoader, String classNameOrInternalName)
      throws IOException, ClassNotFoundException {
    String internalName = classNameOrInternalName.replace('.', '/');
    ClassInfo classInfo = readSingleClass(classLoader, internalName);
    resolveHierarchy(classInfo, new HashSet<>());
    return classInfo;
  }

  /**
   * Resolves a referenced dependency class, translating {@link ClassNotFoundException} into
   * {@link NoClassDefFoundError} just as JVM linking does.
   */
  ClassInfo resolveClassOrLinkageError(@Nullable ClassLoader classLoader,
      String classNameOrInternalName) throws IOException {
    String internalName = classNameOrInternalName.replace('.', '/');
    try {
      return resolveClass(classLoader, internalName);
    } catch (ClassNotFoundException e) {
      NoClassDefFoundError error = new NoClassDefFoundError(internalName);
      error.initCause(e);
      throw error;
    }
  }

  /**
   * Validates the full superclass and interface hierarchy of an already-parsed {@link ClassInfo}.
   */
  void resolveHierarchy(ClassInfo classInfo) throws IOException {
    resolveHierarchy(classInfo, new HashSet<>());
  }

  private void resolveHierarchy(ClassInfo classInfo, Set<ClassCacheKey> resolving)
      throws IOException {
    ClassCacheKey key = new ClassCacheKey(classInfo.getDefiningClassLoader(),
        classInfo.getInternalName());
    if (validatedHierarchies.contains(key)) {
      return;
    }
    if (!resolving.add(key)) {
      throw new ClassCircularityError(classInfo.getInternalName());
    }
    try {
      String superName = classInfo.getSuperInternalName();
      if (superName != null) {
        ClassInfo superInfo = resolveDependency(classInfo.getDefiningClassLoader(), superName);
        resolveHierarchy(superInfo, resolving);
      }
      for (String ifaceName : classInfo.getInterfaceInternalNames()) {
        ClassInfo ifaceInfo = resolveDependency(classInfo.getDefiningClassLoader(), ifaceName);
        resolveHierarchy(ifaceInfo, resolving);
      }
      validatedHierarchies.add(key);
    } finally {
      resolving.remove(key);
    }
  }

  private ClassInfo resolveDependency(@Nullable ClassLoader definingClassLoader,
      String internalName) throws IOException {
    try {
      return readSingleClass(definingClassLoader, internalName);
    } catch (ClassNotFoundException e) {
      NoClassDefFoundError error = new NoClassDefFoundError(internalName);
      error.initCause(e);
      throw error;
    }
  }

  /**
   * Returns {@code true} if {@code candidate} is equal to or extends/implements
   * {@code targetInternalName}.
   */
  boolean isAssignableFrom(String targetInternalName, ClassInfo candidate) throws IOException {
    Set<ClassCacheKey> visited = new HashSet<>();
    Deque<ClassInfo> queue = new ArrayDeque<>();
    queue.add(candidate);
    while (!queue.isEmpty()) {
      ClassInfo current = queue.remove();
      if (targetInternalName.equals(current.getInternalName())) {
        return true;
      }
      ClassCacheKey key = new ClassCacheKey(current.getDefiningClassLoader(),
          current.getInternalName());
      if (!visited.add(key)) {
        continue;
      }
      if (current.getSuperInternalName() != null) {
        queue.add(resolveClassOrLinkageError(
            current.getDefiningClassLoader(), current.getSuperInternalName()));
      }
      for (String iface : current.getInterfaceInternalNames()) {
        queue.add(resolveClassOrLinkageError(current.getDefiningClassLoader(), iface));
      }
    }
    return false;
  }

  /**
   * Creates a {@link BoundType} for a root class with its own formal type parameters bound to
   * themselves (preserving upper bounds for unresolved type variables).
   */
  BoundType createRootBoundType(ClassInfo classInfo) {
    return createBoundType(classInfo, Collections.emptyList(), null);
  }

  /**
   * Creates a {@link BoundType} from a concrete {@link GenericType.ClassType}.
   */
  BoundType createBoundType(GenericType.ClassType classType, @Nullable ClassLoader fallbackLoader)
      throws IOException {
    ClassLoader loader = classType.getOriginClassLoader() != null
        ? classType.getOriginClassLoader() : fallbackLoader;
    ClassInfo classInfo = resolveClassOrLinkageError(loader, classType.getInternalName());
    return createBoundType(classInfo, classType.getTypeArguments(), classType.getOwnerType());
  }

  private BoundType createBoundType(ClassInfo classInfo, List<GenericType> typeArguments,
      @Nullable GenericType.ClassType ownerType) {
    Map<String, GenericType> env = new HashMap<>();
    if (ownerType != null) {
      try {
        BoundType ownerBound = createBoundType(ownerType, classInfo.getDefiningClassLoader());
        env.putAll(ownerBound.getTypeArgs());
      } catch (IOException | LinkageError ignored) {
        // Owner type is only needed if inner class references enclosing type variables.
      }
    }
    List<TypeParameterInfo> params = classInfo.getTypeParameters();
    if (!params.isEmpty()) {
      if (typeArguments.size() == params.size()) {
        for (int i = 0; i < params.size(); i++) {
          env.put(params.get(i).getName(), typeArguments.get(i));
        }
      } else {
        for (TypeParameterInfo param : params) {
          List<GenericType> boundTypes = new ArrayList<>(param.getBounds().size());
          for (GenericType bound : param.getBounds()) {
            boundTypes.add(bound.withOriginClassLoader(classInfo.getDefiningClassLoader()));
          }
          env.put(param.getName(), new GenericType.TypeVariableType(param.getName(), boundTypes));
        }
      }
    }
    return new BoundType(classInfo, env);
  }

  /**
   * Returns the superclass {@link BoundType} of {@code current}, or {@code null} for
   * {@link Object} and interfaces.
   */
  @Nullable
  BoundType getSuperClass(BoundType current) throws IOException {
    ClassInfo info = current.getClassInfo();
    if (info.getSuperInternalName() == null) {
      return null;
    }
    GenericType rawSuper = info.getSuperClassType() != null
        ? info.getSuperClassType()
        : GenericType.ClassType.raw(info.getSuperInternalName());
    GenericType resolved = resolveType(current, rawSuper);
    if (resolved instanceof GenericType.ClassType) {
      return createBoundType((GenericType.ClassType) resolved, info.getDefiningClassLoader());
    }
    ClassInfo superInfo = resolveClassOrLinkageError(
        info.getDefiningClassLoader(), info.getSuperInternalName());
    return createRootBoundType(superInfo);
  }

  /**
   * Returns the direct superinterface {@link BoundType}s of {@code current}.
   */
  List<BoundType> getInterfaces(BoundType current) throws IOException {
    ClassInfo info = current.getClassInfo();
    List<GenericType> ifaceTypes = info.getInterfaceTypes();
    if (ifaceTypes.isEmpty() && info.getInterfaceInternalNames().isEmpty()) {
      return Collections.emptyList();
    }
    List<BoundType> result = new ArrayList<>();
    if (!ifaceTypes.isEmpty()) {
      for (GenericType ifaceType : ifaceTypes) {
        GenericType resolved = resolveType(current, ifaceType);
        if (resolved instanceof GenericType.ClassType) {
          result.add(createBoundType(
              (GenericType.ClassType) resolved, info.getDefiningClassLoader()));
        }
      }
    } else {
      for (String ifaceName : info.getInterfaceInternalNames()) {
        ClassInfo ifaceInfo = resolveClassOrLinkageError(
            info.getDefiningClassLoader(), ifaceName);
        result.add(createRootBoundType(ifaceInfo));
      }
    }
    return result;
  }

  /**
   * Finds the {@link BoundType} corresponding to {@code targetInternalName} in the supertype
   * hierarchy of {@code start}, substituting generic type arguments along the way.
   */
  @Nullable
  BoundType resolveSupertype(BoundType start, String targetInternalName) throws IOException {
    Set<ClassCacheKey> visited = new HashSet<>();
    Deque<BoundType> queue = new ArrayDeque<>();
    queue.add(start);
    while (!queue.isEmpty()) {
      BoundType current = queue.remove();
      ClassInfo info = current.getClassInfo();
      if (targetInternalName.equals(info.getInternalName())) {
        return current;
      }
      ClassCacheKey key = new ClassCacheKey(info.getDefiningClassLoader(), info.getInternalName());
      if (!visited.add(key)) {
        continue;
      }
      BoundType superClass = getSuperClass(current);
      if (superClass != null) {
        queue.add(superClass);
      }
      queue.addAll(getInterfaces(current));
    }
    return null;
  }

  /**
   * Walks the class hierarchy starting at {@code start} up through its superclasses, matching
   * Guava's {@code TypeToken.getTypes().classes()} order.
   */
  List<BoundType> getClassHierarchy(BoundType start) throws IOException {
    List<BoundType> result = new ArrayList<>();
    Set<ClassCacheKey> visited = new HashSet<>();
    BoundType current = start;
    while (current != null) {
      ClassCacheKey key = new ClassCacheKey(current.getClassInfo().getDefiningClassLoader(),
          current.getClassInfo().getInternalName());
      if (!visited.add(key)) {
        break;
      }
      result.add(current);
      current = getSuperClass(current);
    }
    return result;
  }

  /**
   * Resolves a generic type declared inside {@code owner} by binding its origin classloader and
   * substituting {@code owner}'s type variable bindings.
   */
  GenericType resolveType(BoundType owner, GenericType declaredType) {
    GenericType withOrigin = declaredType.withOriginClassLoader(
        owner.getClassInfo().getDefiningClassLoader());
    return withOrigin.substitute(owner.getTypeArgs());
  }

  @Nullable
  private ResolvedClassSource findResourceWithDefiningLoader(@Nullable ClassLoader cl,
      String internalName) {
    String resourceName = internalName + ".class";
    if (cl == null || cl == ClassLoader.getPlatformClassLoader()) {
      return findPlatformClassSource(internalName);
    }
    if (cl instanceof CloseableClassLoader) {
      return findResourceWithDefiningLoader(cl.getParent(), internalName);
    }
    if (cl instanceof PackageFilterClassLoader || cl instanceof FilterClassLoader) {
      ResolvedClassSource platform = findPlatformClassSource(internalName);
      if (platform != null) {
        return platform;
      }
      if (cl.getResource(resourceName) == null) {
        return null;
      }
      return findResourceWithDefiningLoader(cl.getParent(), internalName);
    }
    if (cl instanceof CombineClassLoader) {
      ResolvedClassSource fromParent = findResourceWithDefiningLoader(cl.getParent(), internalName);
      if (fromParent != null) {
        return fromParent;
      }
      for (ClassLoader delegate : ((CombineClassLoader) cl).getDelegates()) {
        ResolvedClassSource fromDelegate = findResourceWithDefiningLoader(delegate, internalName);
        if (fromDelegate != null) {
          return fromDelegate;
        }
      }
      return null;
    }
    if (cl instanceof URLClassLoader) {
      ResolvedClassSource fromParent = findResourceWithDefiningLoader(cl.getParent(), internalName);
      if (fromParent != null) {
        return fromParent;
      }
      URL url = ((URLClassLoader) cl).findResource(resourceName);
      if (url != null) {
        return ResolvedClassSource.fromUrl(url, cl);
      }
      return null;
    }
    ResolvedClassSource fromParent = findResourceWithDefiningLoader(cl.getParent(), internalName);
    if (fromParent != null) {
      return fromParent;
    }
    URL url = cl.getResource(resourceName);
    if (url != null) {
      return ResolvedClassSource.fromUrl(url, cl);
    }
    return null;
  }

  @Nullable
  private ResolvedClassSource findPlatformClassSource(String internalName) {
    ClassLoader platformLoader = ClassLoader.getPlatformClassLoader();
    String resourceName = internalName + ".class";
    if (platformLoader.getResource(resourceName) == null) {
      return null;
    }
    ClassCacheKey key = new ClassCacheKey(platformLoader, internalName);
    ClassInfo cached = classCache.get(key);
    if (cached != null) {
      return ResolvedClassSource.fromPlatform(cached);
    }
    try {
      Class<?> cls = Class.forName(internalName.replace('/', '.'), false, platformLoader);
      ClassInfo info = ClassInfo.fromPlatformClass(cls, platformLoader);
      classCache.put(key, info);
      validatedHierarchies.add(key);
      return ResolvedClassSource.fromPlatform(info);
    } catch (ClassNotFoundException e) {
      return null;
    }
  }

  private static byte[] readBytes(URL url) throws IOException {
    URLConnection connection = url.openConnection();
    // Avoid JarURLConnection caching bug (CDAP-14062) when closing streams concurrently.
    connection.setUseCaches(false);
    try (InputStream is = connection.getInputStream()) {
      return ByteStreams.toByteArray(is);
    }
  }

  private static ClassInfo parseClassBytecode(byte[] bytecode, String expectedInternalName,
      ClassLoader definingClassLoader) {
    validateClassFileHeader(bytecode, expectedInternalName);

    ClassInfoBuilder builder = new ClassInfoBuilder(definingClassLoader);
    try {
      ClassReader reader = new ClassReader(bytecode);
      reader.accept(builder, ClassReader.SKIP_CODE | ClassReader.SKIP_DEBUG
          | ClassReader.SKIP_FRAMES);
    } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
      ClassFormatError error = new ClassFormatError(
          "Failed to parse class bytecode for " + expectedInternalName.replace('/', '.')
              + ": " + e.getMessage());
      error.initCause(e);
      throw error;
    }

    ClassInfo info = builder.build();
    if (!expectedInternalName.equals(info.getInternalName())) {
      throw new NoClassDefFoundError(
          expectedInternalName + " (wrong name: " + info.getInternalName() + ")");
    }
    return info;
  }

  private static void validateClassFileHeader(byte[] bytecode, String internalName) {
    if (bytecode.length < 8) {
      throw new ClassFormatError("Truncated class file for " + internalName.replace('/', '.'));
    }
    int magic = ((bytecode[0] & 0xFF) << 24)
        | ((bytecode[1] & 0xFF) << 16)
        | ((bytecode[2] & 0xFF) << 8)
        | (bytecode[3] & 0xFF);
    if (magic != CLASS_FILE_MAGIC) {
      throw new ClassFormatError(
          "Incompatible magic value for " + internalName.replace('/', '.'));
    }
    int majorVersion = ((bytecode[6] & 0xFF) << 8) | (bytecode[7] & 0xFF);
    if (majorVersion > RUNTIME_MAJOR_VERSION) {
      throw new UnsupportedClassVersionError(String.format(
          "%s has been compiled by a more recent version of the Java Runtime (class file version "
              + "%d.0), this version of the Java Runtime only recognizes class file versions up "
              + "to %d.0",
          internalName.replace('/', '.'), majorVersion, RUNTIME_MAJOR_VERSION));
    }
  }

  @Nullable
  private static String getPackageName(String internalName) {
    int idx = internalName.lastIndexOf('/');
    return idx < 0 ? null : internalName.substring(0, idx).replace('/', '.');
  }

  static GenericType parseTypeSignature(String signature) {
    GenericType[] holder = new GenericType[1];
    try {
      new SignatureReader(signature).acceptType(new TypeSignatureBuilder(t -> holder[0] = t));
    } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
      GenericSignatureFormatError error = new GenericSignatureFormatError(
          "Invalid generic type signature: " + signature);
      error.initCause(e);
      throw error;
    }
    if (holder[0] == null) {
      throw new GenericSignatureFormatError("Empty generic type signature: " + signature);
    }
    return holder[0];
  }

  private static GenericType parseMethodReturnTypeSignature(String signature) {
    GenericType[] holder = new GenericType[1];
    try {
      new SignatureReader(signature).accept(new SignatureVisitor(Opcodes.ASM7) {
        @Override
        public SignatureVisitor visitClassBound() {
          return NOOP_SIGNATURE_VISITOR;
        }

        @Override
        public SignatureVisitor visitInterfaceBound() {
          return NOOP_SIGNATURE_VISITOR;
        }

        @Override
        public SignatureVisitor visitParameterType() {
          return NOOP_SIGNATURE_VISITOR;
        }

        @Override
        public SignatureVisitor visitExceptionType() {
          return NOOP_SIGNATURE_VISITOR;
        }

        @Override
        public SignatureVisitor visitReturnType() {
          return new TypeSignatureBuilder(t -> holder[0] = t);
        }
      });
    } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
      GenericSignatureFormatError error = new GenericSignatureFormatError(
          "Invalid generic method signature: " + signature);
      error.initCause(e);
      throw error;
    }
    if (holder[0] == null) {
      throw new GenericSignatureFormatError(
          "Missing return type in method signature: " + signature);
    }
    return holder[0];
  }

  private static final class ResolvedClassSource {
    @Nullable
    final URL resourceUrl;
    @Nullable
    final ClassLoader definingClassLoader;
    @Nullable
    final ClassInfo platformClassInfo;

    private ResolvedClassSource(@Nullable URL resourceUrl,
        @Nullable ClassLoader definingClassLoader, @Nullable ClassInfo platformClassInfo) {
      this.resourceUrl = resourceUrl;
      this.definingClassLoader = definingClassLoader;
      this.platformClassInfo = platformClassInfo;
    }

    static ResolvedClassSource fromUrl(URL url, ClassLoader definingClassLoader) {
      return new ResolvedClassSource(url, definingClassLoader, null);
    }

    static ResolvedClassSource fromPlatform(ClassInfo platformClassInfo) {
      return new ResolvedClassSource(null, platformClassInfo.getDefiningClassLoader(),
          platformClassInfo);
    }
  }

  private static final class ClassCacheKey {
    @Nullable
    private final ClassLoader classLoader;
    private final String internalName;

    ClassCacheKey(@Nullable ClassLoader classLoader, String internalName) {
      this.classLoader = classLoader;
      this.internalName = internalName;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ClassCacheKey)) {
        return false;
      }
      ClassCacheKey that = (ClassCacheKey) o;
      return classLoader == that.classLoader && internalName.equals(that.internalName);
    }

    @Override
    public int hashCode() {
      return 31 * System.identityHashCode(classLoader) + internalName.hashCode();
    }
  }

  /**
   * Parsed representation of a formal type parameter and its upper bounds.
   */
  static final class TypeParameterInfo {
    private final String name;
    private final List<GenericType> bounds;

    TypeParameterInfo(String name, List<GenericType> bounds) {
      this.name = name;
      this.bounds = Collections.unmodifiableList(bounds);
    }

    String getName() {
      return name;
    }

    List<GenericType> getBounds() {
      return bounds;
    }
  }

  /**
   * Parsed representation of {@link Requirements} annotation values.
   */
  static final class RequirementsInfo {
    private final List<String> datasetTypes;
    private final List<String> capabilities;

    RequirementsInfo(List<String> datasetTypes, List<String> capabilities) {
      this.datasetTypes = Collections.unmodifiableList(datasetTypes);
      this.capabilities = Collections.unmodifiableList(capabilities);
    }

    List<String> getDatasetTypes() {
      return datasetTypes;
    }

    List<String> getCapabilities() {
      return capabilities;
    }
  }

  /**
   * Parsed representation of {@link Metadata} annotation values.
   */
  static final class MetadataInfo {
    private final List<String> tags;
    private final Map<String, String> properties;

    MetadataInfo(List<String> tags, Map<String, String> properties) {
      this.tags = Collections.unmodifiableList(tags);
      this.properties = Collections.unmodifiableMap(properties);
    }

    List<String> getTags() {
      return tags;
    }

    Map<String, String> getProperties() {
      return properties;
    }
  }

  /**
   * Parsed representation of a field declaration from bytecode.
   */
  static final class FieldInfo {
    private final int access;
    private final String name;
    private final GenericType type;
    @Nullable
    private final String nameAnnotation;
    @Nullable
    private final String descriptionAnnotation;
    private final boolean macroAnnotation;
    private final boolean nullableAnnotation;

    FieldInfo(int access, String name, GenericType type, @Nullable String nameAnnotation,
        @Nullable String descriptionAnnotation, boolean macroAnnotation,
        boolean nullableAnnotation) {
      this.access = access;
      this.name = name;
      this.type = type;
      this.nameAnnotation = nameAnnotation;
      this.descriptionAnnotation = descriptionAnnotation;
      this.macroAnnotation = macroAnnotation;
      this.nullableAnnotation = nullableAnnotation;
    }

    int getAccess() {
      return access;
    }

    String getName() {
      return name;
    }

    GenericType getType() {
      return type;
    }

    @Nullable
    String getNameAnnotation() {
      return nameAnnotation;
    }

    @Nullable
    String getDescriptionAnnotation() {
      return descriptionAnnotation;
    }

    boolean hasMacroAnnotation() {
      return macroAnnotation;
    }

    boolean hasNullableAnnotation() {
      return nullableAnnotation;
    }

    boolean isTransient() {
      return (access & Opcodes.ACC_TRANSIENT) != 0;
    }

    boolean isStatic() {
      return (access & Opcodes.ACC_STATIC) != 0;
    }

    boolean isSynthetic() {
      return (access & Opcodes.ACC_SYNTHETIC) != 0;
    }
  }

  /**
   * Parsed representation of a zero-argument public non-static interface method for schema
   * generation.
   */
  static final class MethodInfo {
    private final int access;
    private final String name;
    private final GenericType returnType;

    MethodInfo(int access, String name, GenericType returnType) {
      this.access = access;
      this.name = name;
      this.returnType = returnType;
    }

    int getAccess() {
      return access;
    }

    String getName() {
      return name;
    }

    GenericType getReturnType() {
      return returnType;
    }
  }

  /**
   * Immutable metadata of a class extracted from bytecode (or trusted JDK platform reflection).
   */
  static final class ClassInfo {
    private final int access;
    private final String internalName;
    private final String simpleName;
    @Nullable
    private final String superInternalName;
    private final List<String> interfaceInternalNames;
    private final List<TypeParameterInfo> typeParameters;
    @Nullable
    private final GenericType superClassType;
    private final List<GenericType> interfaceTypes;
    private final boolean publicNoArgConstructor;
    private final List<FieldInfo> fields;
    private final List<MethodInfo> getterMethods;
    private final List<String> enumConstants;
    private final ClassLoader definingClassLoader;
    @Nullable
    private final String pluginType;
    @Nullable
    private final String nameAnnotation;
    @Nullable
    private final String categoryAnnotation;
    @Nullable
    private final String descriptionAnnotation;
    @Nullable
    private final RequirementsInfo requirementsAnnotation;
    @Nullable
    private final MetadataInfo metadataAnnotation;
    private final boolean nullableAnnotation;
    private final boolean nonnullAnnotation;

    ClassInfo(int access, String internalName, String simpleName,
        @Nullable String superInternalName, List<String> interfaceInternalNames,
        List<TypeParameterInfo> typeParameters, @Nullable GenericType superClassType,
        List<GenericType> interfaceTypes, boolean publicNoArgConstructor,
        List<FieldInfo> fields, List<MethodInfo> getterMethods, List<String> enumConstants,
        ClassLoader definingClassLoader, @Nullable String pluginType,
        @Nullable String nameAnnotation, @Nullable String categoryAnnotation,
        @Nullable String descriptionAnnotation, @Nullable RequirementsInfo requirementsAnnotation,
        @Nullable MetadataInfo metadataAnnotation, boolean nullableAnnotation,
        boolean nonnullAnnotation) {
      this.access = access;
      this.internalName = internalName;
      this.simpleName = simpleName;
      this.superInternalName = superInternalName;
      this.interfaceInternalNames = Collections.unmodifiableList(interfaceInternalNames);
      this.typeParameters = Collections.unmodifiableList(typeParameters);
      this.superClassType = superClassType;
      this.interfaceTypes = Collections.unmodifiableList(interfaceTypes);
      this.publicNoArgConstructor = publicNoArgConstructor;
      this.fields = Collections.unmodifiableList(fields);
      this.getterMethods = Collections.unmodifiableList(getterMethods);
      this.enumConstants = Collections.unmodifiableList(enumConstants);
      this.definingClassLoader = definingClassLoader;
      this.pluginType = pluginType;
      this.nameAnnotation = nameAnnotation;
      this.categoryAnnotation = categoryAnnotation;
      this.descriptionAnnotation = descriptionAnnotation;
      this.requirementsAnnotation = requirementsAnnotation;
      this.metadataAnnotation = metadataAnnotation;
      this.nullableAnnotation = nullableAnnotation;
      this.nonnullAnnotation = nonnullAnnotation;
    }

    /**
     * Builds a {@link ClassInfo} for a trusted JDK platform class without initializing it or
     * parsing runtime annotations.
     */
    static ClassInfo fromPlatformClass(Class<?> cls, ClassLoader platformClassLoader) {
      final String internalName = cls.getName().replace('.', '/');
      Class<?> superClass = cls.getSuperclass();
      final String superInternalName =
          superClass == null ? null : superClass.getName().replace('.', '/');

      List<String> ifaceNames = new ArrayList<>();
      for (Class<?> iface : cls.getInterfaces()) {
        ifaceNames.add(iface.getName().replace('.', '/'));
      }

      List<TypeParameterInfo> typeParams = new ArrayList<>();
      for (TypeVariable<?> tv : cls.getTypeParameters()) {
        List<GenericType> bounds = new ArrayList<>();
        for (java.lang.reflect.Type bound : tv.getBounds()) {
          bounds.add(GenericType.fromReflectType(bound));
        }
        typeParams.add(new TypeParameterInfo(tv.getName(), bounds));
      }

      java.lang.reflect.Type genericSuper = cls.getGenericSuperclass();
      final GenericType superType = genericSuper == null
          ? null : GenericType.fromReflectType(genericSuper);

      List<GenericType> ifaceTypes = new ArrayList<>();
      for (java.lang.reflect.Type genericIface : cls.getGenericInterfaces()) {
        ifaceTypes.add(GenericType.fromReflectType(genericIface));
      }

      boolean hasPublicNoArg = false;
      for (Constructor<?> ctor : cls.getDeclaredConstructors()) {
        if (Modifier.isPublic(ctor.getModifiers()) && ctor.getParameterCount() == 0) {
          hasPublicNoArg = true;
          break;
        }
      }

      List<FieldInfo> fields = new ArrayList<>();
      List<String> enumConstants = new ArrayList<>();
      for (Field field : cls.getDeclaredFields()) {
        if (field.isEnumConstant()) {
          enumConstants.add(field.getName());
        }
        int mods = field.getModifiers();
        if (field.isSynthetic()) {
          mods |= Opcodes.ACC_SYNTHETIC;
        }
        fields.add(new FieldInfo(mods, field.getName(),
            GenericType.fromReflectType(field.getGenericType()),
            null, null, false, false));
      }

      List<MethodInfo> getters = new ArrayList<>();
      if (cls.isInterface()) {
        for (Method method : cls.getDeclaredMethods()) {
          int mods = method.getModifiers();
          if (Modifier.isPublic(mods) && !Modifier.isStatic(mods) && !method.isSynthetic()
              && method.getParameterCount() == 0) {
            getters.add(new MethodInfo(mods, method.getName(),
                GenericType.fromReflectType(method.getGenericReturnType())));
          }
        }
      }

      int access = cls.getModifiers();
      if (cls.isEnum()) {
        access |= Opcodes.ACC_ENUM;
      }
      return new ClassInfo(access, internalName, cls.getSimpleName(), superInternalName,
          ifaceNames, typeParams, superType, ifaceTypes, hasPublicNoArg, fields, getters,
          enumConstants, platformClassLoader, null, null, null, null, null, null, false, false);
    }

    int getAccess() {
      return access;
    }

    String getInternalName() {
      return internalName;
    }

    String getClassName() {
      return internalName.replace('/', '.');
    }

    String getSimpleName() {
      return simpleName;
    }

    @Nullable
    String getSuperInternalName() {
      return superInternalName;
    }

    List<String> getInterfaceInternalNames() {
      return interfaceInternalNames;
    }

    List<TypeParameterInfo> getTypeParameters() {
      return typeParameters;
    }

    @Nullable
    GenericType getSuperClassType() {
      return superClassType;
    }

    List<GenericType> getInterfaceTypes() {
      return interfaceTypes;
    }

    boolean hasPublicNoArgConstructor() {
      return publicNoArgConstructor;
    }

    boolean isInterface() {
      return (access & Opcodes.ACC_INTERFACE) != 0;
    }

    boolean isEnum() {
      return (access & Opcodes.ACC_ENUM) != 0 && ENUM_INTERNAL_NAME.equals(superInternalName);
    }

    List<FieldInfo> getFields() {
      return fields;
    }

    List<MethodInfo> getGetterMethods() {
      return getterMethods;
    }

    List<String> getEnumConstants() {
      return enumConstants;
    }

    ClassLoader getDefiningClassLoader() {
      return definingClassLoader;
    }

    boolean isPlugin() {
      return pluginType != null;
    }

    @Nullable
    String getPluginType() {
      return pluginType;
    }

    @Nullable
    String getNameAnnotation() {
      return nameAnnotation;
    }

    @Nullable
    String getCategoryAnnotation() {
      return categoryAnnotation;
    }

    @Nullable
    String getDescriptionAnnotation() {
      return descriptionAnnotation;
    }

    @Nullable
    RequirementsInfo getRequirementsAnnotation() {
      return requirementsAnnotation;
    }

    @Nullable
    MetadataInfo getMetadataAnnotation() {
      return metadataAnnotation;
    }

    boolean hasNullableAnnotation() {
      return nullableAnnotation;
    }

    boolean hasNonnullAnnotation() {
      return nonnullAnnotation;
    }
  }

  /**
   * Pairs a resolved {@link ClassInfo} with its substituted generic type argument environment.
   */
  static final class BoundType {
    private final ClassInfo classInfo;
    private final Map<String, GenericType> typeArgs;

    BoundType(ClassInfo classInfo, Map<String, GenericType> typeArgs) {
      this.classInfo = classInfo;
      this.typeArgs = Collections.unmodifiableMap(typeArgs);
    }

    ClassInfo getClassInfo() {
      return classInfo;
    }

    Map<String, GenericType> getTypeArgs() {
      return typeArgs;
    }

    @Nullable
    GenericType getTypeArgument(int index) {
      List<TypeParameterInfo> params = classInfo.getTypeParameters();
      if (index < 0 || index >= params.size()) {
        return null;
      }
      return typeArgs.get(params.get(index).getName());
    }
  }

  /**
   * Immutable AST representing Java generic types parsed from bytecode descriptors and signatures.
   */
  abstract static class GenericType {

    static final ClassType OBJECT_TYPE = ClassType.raw(OBJECT_INTERNAL_NAME);

    abstract boolean isResolved();

    abstract GenericType withOriginClassLoader(@Nullable ClassLoader originClassLoader);

    abstract GenericType substitute(Map<String, GenericType> env);

    final GenericType getErasure() {
      return getErasure(new HashSet<>());
    }

    abstract GenericType getErasure(Set<String> visitedTypeVars);

    static GenericType fromDescriptor(String descriptor) {
      if (descriptor.length() == 1) {
        return PrimitiveType.of(descriptor.charAt(0));
      }
      if (descriptor.startsWith("[")) {
        return new ArrayType(fromDescriptor(descriptor.substring(1)));
      }
      if (descriptor.startsWith("L") && descriptor.endsWith(";")) {
        return ClassType.raw(descriptor.substring(1, descriptor.length() - 1));
      }
      throw new ClassFormatError("Invalid type descriptor: " + descriptor);
    }

    static GenericType fromReflectType(java.lang.reflect.Type type) {
      if (type instanceof Class<?>) {
        Class<?> cls = (Class<?>) type;
        if (cls.isPrimitive()) {
          return PrimitiveType.of(Type.getDescriptor(cls).charAt(0));
        }
        if (cls.isArray()) {
          return new ArrayType(fromReflectType(cls.getComponentType()));
        }
        return ClassType.raw(cls.getName().replace('.', '/'));
      }
      if (type instanceof ParameterizedType) {
        ParameterizedType pt = (ParameterizedType) type;
        Class<?> raw = (Class<?>) pt.getRawType();
        List<GenericType> args = new ArrayList<>();
        for (java.lang.reflect.Type arg : pt.getActualTypeArguments()) {
          args.add(fromReflectType(arg));
        }
        ClassType owner = null;
        if (pt.getOwnerType() != null) {
          GenericType ownerGen = fromReflectType(pt.getOwnerType());
          if (ownerGen instanceof ClassType) {
            owner = (ClassType) ownerGen;
          }
        }
        return new ClassType(raw.getName().replace('.', '/'), args, owner, null);
      }
      if (type instanceof GenericArrayType) {
        return new ArrayType(fromReflectType(((GenericArrayType) type).getGenericComponentType()));
      }
      if (type instanceof TypeVariable<?>) {
        return new TypeVariableType(((TypeVariable<?>) type).getName(), Collections.emptyList());
      }
      if (type instanceof WildcardType) {
        WildcardType wt = (WildcardType) type;
        java.lang.reflect.Type[] lowerBounds = wt.getLowerBounds();
        if (lowerBounds.length > 0) {
          return WildcardTypeNode.superBound(fromReflectType(lowerBounds[0]));
        }
        java.lang.reflect.Type[] upperBounds = wt.getUpperBounds();
        if (upperBounds.length > 0 && upperBounds[0] != Object.class) {
          return WildcardTypeNode.extendsBound(fromReflectType(upperBounds[0]));
        }
        return WildcardTypeNode.unbounded();
      }
      return OBJECT_TYPE;
    }

    static final class PrimitiveType extends GenericType {
      static final PrimitiveType BOOLEAN = new PrimitiveType('Z', "boolean");
      static final PrimitiveType BYTE = new PrimitiveType('B', "byte");
      static final PrimitiveType CHAR = new PrimitiveType('C', "char");
      static final PrimitiveType SHORT = new PrimitiveType('S', "short");
      static final PrimitiveType INT = new PrimitiveType('I', "int");
      static final PrimitiveType LONG = new PrimitiveType('J', "long");
      static final PrimitiveType FLOAT = new PrimitiveType('F', "float");
      static final PrimitiveType DOUBLE = new PrimitiveType('D', "double");
      static final PrimitiveType VOID = new PrimitiveType('V', "void");

      private final char descriptor;
      private final String name;

      private PrimitiveType(char descriptor, String name) {
        this.descriptor = descriptor;
        this.name = name;
      }

      static PrimitiveType of(char descriptor) {
        switch (descriptor) {
          case 'Z':
            return BOOLEAN;
          case 'B':
            return BYTE;
          case 'C':
            return CHAR;
          case 'S':
            return SHORT;
          case 'I':
            return INT;
          case 'J':
            return LONG;
          case 'F':
            return FLOAT;
          case 'D':
            return DOUBLE;
          case 'V':
            return VOID;
          default:
            throw new ClassFormatError("Unknown primitive descriptor: " + descriptor);
        }
      }

      char getDescriptor() {
        return descriptor;
      }

      String getName() {
        return name;
      }

      @Override
      boolean isResolved() {
        return true;
      }

      @Override
      GenericType withOriginClassLoader(@Nullable ClassLoader originClassLoader) {
        return this;
      }

      @Override
      GenericType substitute(Map<String, GenericType> env) {
        return this;
      }

      @Override
      GenericType getErasure(Set<String> visitedTypeVars) {
        return this;
      }

      @Override
      public String toString() {
        return name;
      }
    }

    static final class ClassType extends GenericType {
      private final String internalName;
      private final List<GenericType> typeArguments;
      @Nullable
      private final ClassType ownerType;
      @Nullable
      private final ClassLoader originClassLoader;

      ClassType(String internalName, List<GenericType> typeArguments,
          @Nullable ClassType ownerType, @Nullable ClassLoader originClassLoader) {
        this.internalName = internalName;
        this.typeArguments = Collections.unmodifiableList(typeArguments);
        this.ownerType = ownerType;
        this.originClassLoader = originClassLoader;
      }

      static ClassType raw(String internalName) {
        return new ClassType(internalName, Collections.emptyList(), null, null);
      }

      String getInternalName() {
        return internalName;
      }

      List<GenericType> getTypeArguments() {
        return typeArguments;
      }

      @Nullable
      ClassType getOwnerType() {
        return ownerType;
      }

      @Nullable
      ClassLoader getOriginClassLoader() {
        return originClassLoader;
      }

      @Override
      boolean isResolved() {
        for (GenericType arg : typeArguments) {
          if (!arg.isResolved()) {
            return false;
          }
        }
        return true;
      }

      @Override
      ClassType withOriginClassLoader(@Nullable ClassLoader originClassLoader) {
        ClassLoader effective = this.originClassLoader != null
            ? this.originClassLoader : originClassLoader;
        List<GenericType> boundArgs = new ArrayList<>(typeArguments.size());
        for (GenericType arg : typeArguments) {
          boundArgs.add(arg.withOriginClassLoader(originClassLoader));
        }
        ClassType boundOwner = ownerType != null
            ? ownerType.withOriginClassLoader(originClassLoader) : null;
        return new ClassType(internalName, boundArgs, boundOwner, effective);
      }

      @Override
      GenericType substitute(Map<String, GenericType> env) {
        if (typeArguments.isEmpty() && ownerType == null) {
          return this;
        }
        List<GenericType> subArgs = new ArrayList<>(typeArguments.size());
        for (GenericType arg : typeArguments) {
          subArgs.add(arg.substitute(env));
        }
        ClassType subOwner = null;
        if (ownerType != null) {
          GenericType ownerResult = ownerType.substitute(env);
          if (ownerResult instanceof ClassType) {
            subOwner = (ClassType) ownerResult;
          }
        }
        return new ClassType(internalName, subArgs, subOwner, originClassLoader);
      }

      @Override
      GenericType getErasure(Set<String> visitedTypeVars) {
        return new ClassType(internalName, Collections.emptyList(), null, originClassLoader);
      }

      @Override
      public String toString() {
        if (typeArguments.isEmpty()) {
          return internalName.replace('/', '.');
        }
        StringBuilder sb = new StringBuilder(internalName.replace('/', '.')).append('<');
        for (int i = 0; i < typeArguments.size(); i++) {
          if (i > 0) {
            sb.append(", ");
          }
          sb.append(typeArguments.get(i));
        }
        return sb.append('>').toString();
      }
    }

    static final class ArrayType extends GenericType {
      private final GenericType componentType;

      ArrayType(GenericType componentType) {
        this.componentType = componentType;
      }

      GenericType getComponentType() {
        return componentType;
      }

      @Override
      boolean isResolved() {
        return componentType.isResolved();
      }

      @Override
      GenericType withOriginClassLoader(@Nullable ClassLoader originClassLoader) {
        return new ArrayType(componentType.withOriginClassLoader(originClassLoader));
      }

      @Override
      GenericType substitute(Map<String, GenericType> env) {
        return new ArrayType(componentType.substitute(env));
      }

      @Override
      GenericType getErasure(Set<String> visitedTypeVars) {
        return new ArrayType(componentType.getErasure(visitedTypeVars));
      }

      @Override
      public String toString() {
        return componentType + "[]";
      }
    }

    static final class TypeVariableType extends GenericType {
      private final String name;
      private final List<GenericType> bounds;

      TypeVariableType(String name, List<GenericType> bounds) {
        this.name = name;
        this.bounds = Collections.unmodifiableList(bounds);
      }

      String getName() {
        return name;
      }

      List<GenericType> getBounds() {
        return bounds;
      }

      @Override
      boolean isResolved() {
        return false;
      }

      @Override
      GenericType withOriginClassLoader(@Nullable ClassLoader originClassLoader) {
        if (bounds.isEmpty()) {
          return this;
        }
        List<GenericType> boundList = new ArrayList<>(bounds.size());
        for (GenericType bound : bounds) {
          boundList.add(bound.withOriginClassLoader(originClassLoader));
        }
        return new TypeVariableType(name, boundList);
      }

      @Override
      GenericType substitute(Map<String, GenericType> env) {
        GenericType replacement = env.get(name);
        return replacement != null ? replacement : this;
      }

      @Override
      GenericType getErasure(Set<String> visitedTypeVars) {
        if (!visitedTypeVars.add(name) || bounds.isEmpty()) {
          return OBJECT_TYPE;
        }
        try {
          return bounds.get(0).getErasure(visitedTypeVars);
        } finally {
          visitedTypeVars.remove(name);
        }
      }

      @Override
      public String toString() {
        return name;
      }
    }

    static final class WildcardTypeNode extends GenericType {
      @Nullable
      private final GenericType upperBound;
      @Nullable
      private final GenericType lowerBound;

      private WildcardTypeNode(@Nullable GenericType upperBound, @Nullable GenericType lowerBound) {
        this.upperBound = upperBound;
        this.lowerBound = lowerBound;
      }

      static WildcardTypeNode unbounded() {
        return new WildcardTypeNode(null, null);
      }

      static WildcardTypeNode extendsBound(GenericType upperBound) {
        return new WildcardTypeNode(upperBound, null);
      }

      static WildcardTypeNode superBound(GenericType lowerBound) {
        return new WildcardTypeNode(null, lowerBound);
      }

      @Override
      boolean isResolved() {
        return false;
      }

      @Override
      GenericType withOriginClassLoader(@Nullable ClassLoader originClassLoader) {
        return new WildcardTypeNode(
            upperBound != null ? upperBound.withOriginClassLoader(originClassLoader) : null,
            lowerBound != null ? lowerBound.withOriginClassLoader(originClassLoader) : null);
      }

      @Override
      GenericType substitute(Map<String, GenericType> env) {
        return new WildcardTypeNode(
            upperBound != null ? upperBound.substitute(env) : null,
            lowerBound != null ? lowerBound.substitute(env) : null);
      }

      @Override
      GenericType getErasure(Set<String> visitedTypeVars) {
        return upperBound != null ? upperBound.getErasure(visitedTypeVars) : OBJECT_TYPE;
      }

      @Override
      public String toString() {
        if (upperBound != null) {
          return "? extends " + upperBound;
        }
        if (lowerBound != null) {
          return "? super " + lowerBound;
        }
        return "?";
      }
    }
  }

  private static final class TypeSignatureBuilder extends SignatureVisitor {
    private final Consumer<GenericType> onComplete;
    private String internalName;
    private List<GenericType> typeArgs;
    @Nullable
    private GenericType.ClassType ownerType;

    TypeSignatureBuilder(Consumer<GenericType> onComplete) {
      super(Opcodes.ASM7);
      this.onComplete = onComplete;
    }

    @Override
    public void visitBaseType(char descriptor) {
      onComplete.accept(GenericType.PrimitiveType.of(descriptor));
    }

    @Override
    public void visitTypeVariable(String name) {
      onComplete.accept(new GenericType.TypeVariableType(name, Collections.emptyList()));
    }

    @Override
    public SignatureVisitor visitArrayType() {
      return new TypeSignatureBuilder(
          component -> onComplete.accept(new GenericType.ArrayType(component)));
    }

    @Override
    public void visitClassType(String name) {
      this.internalName = name;
      this.typeArgs = new ArrayList<>();
    }

    @Override
    public void visitInnerClassType(String name) {
      this.ownerType = new GenericType.ClassType(this.internalName, this.typeArgs,
          this.ownerType, null);
      this.internalName = this.internalName + "$" + name;
      this.typeArgs = new ArrayList<>();
    }

    @Override
    public void visitTypeArgument() {
      this.typeArgs.add(GenericType.WildcardTypeNode.unbounded());
    }

    @Override
    public SignatureVisitor visitTypeArgument(char wildcard) {
      List<GenericType> target = this.typeArgs;
      return new TypeSignatureBuilder(arg -> {
        if (wildcard == SignatureVisitor.INSTANCEOF) {
          target.add(arg);
        } else if (wildcard == SignatureVisitor.EXTENDS) {
          target.add(GenericType.WildcardTypeNode.extendsBound(arg));
        } else if (wildcard == SignatureVisitor.SUPER) {
          target.add(GenericType.WildcardTypeNode.superBound(arg));
        }
      });
    }

    @Override
    public void visitEnd() {
      onComplete.accept(new GenericType.ClassType(internalName, typeArgs, ownerType, null));
    }
  }

  private static final class ClassInfoBuilder extends ClassVisitor {
    private final ClassLoader definingClassLoader;

    private int access;
    private String internalName;
    @Nullable
    private String innerSimpleName;
    private boolean hasInnerClassEntry;
    @Nullable
    private String superInternalName;
    private List<String> interfaceInternalNames = Collections.emptyList();
    private final List<TypeParameterInfo> typeParameters = new ArrayList<>();
    @Nullable
    private GenericType superClassType;
    private final List<GenericType> interfaceTypes = new ArrayList<>();
    private boolean publicNoArgConstructor;
    private final List<FieldInfo> fields = new ArrayList<>();
    private final List<MethodInfo> getterMethods = new ArrayList<>();
    private final List<String> enumConstants = new ArrayList<>();

    @Nullable
    private String pluginType;
    @Nullable
    private String nameAnnotation;
    @Nullable
    private String categoryAnnotation;
    @Nullable
    private String descriptionAnnotation;
    @Nullable
    private RequirementsInfo requirementsAnnotation;
    @Nullable
    private MetadataInfo metadataAnnotation;
    private boolean nullableAnnotation;
    private boolean nonnullAnnotation;

    ClassInfoBuilder(ClassLoader definingClassLoader) {
      super(Opcodes.ASM7);
      this.definingClassLoader = definingClassLoader;
    }

    @Override
    public void visit(int version, int access, String name, @Nullable String signature,
        @Nullable String superName, @Nullable String[] interfaces) {
      this.access = access;
      this.internalName = name;
      this.superInternalName = superName;
      if (interfaces != null && interfaces.length > 0) {
        List<String> ifaceList = new ArrayList<>(interfaces.length);
        Collections.addAll(ifaceList, interfaces);
        this.interfaceInternalNames = ifaceList;
      }
      if (signature != null) {
        parseClassSignature(signature);
      }
    }

    private void parseClassSignature(String signature) {
      try {
        new SignatureReader(signature).accept(new SignatureVisitor(Opcodes.ASM7) {
          @Nullable
          private String currentParam;
          @Nullable
          private List<GenericType> currentBounds;

          @Override
          public void visitFormalTypeParameter(String name) {
            flushParam();
            currentParam = name;
            currentBounds = new ArrayList<>();
          }

          @Override
          public SignatureVisitor visitClassBound() {
            List<GenericType> bounds = currentBounds;
            return new TypeSignatureBuilder(bounds::add);
          }

          @Override
          public SignatureVisitor visitInterfaceBound() {
            List<GenericType> bounds = currentBounds;
            return new TypeSignatureBuilder(bounds::add);
          }

          @Override
          public SignatureVisitor visitSuperclass() {
            flushParam();
            return new TypeSignatureBuilder(t -> superClassType = t);
          }

          @Override
          public SignatureVisitor visitInterface() {
            flushParam();
            return new TypeSignatureBuilder(interfaceTypes::add);
          }

          private void flushParam() {
            if (currentParam != null && currentBounds != null) {
              typeParameters.add(new TypeParameterInfo(currentParam, currentBounds));
              currentParam = null;
              currentBounds = null;
            }
          }
        });
      } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
        GenericSignatureFormatError error = new GenericSignatureFormatError(
            "Invalid generic class signature on " + internalName + ": " + signature);
        error.initCause(e);
        throw error;
      }
    }

    @Override
    public void visitInnerClass(String name, @Nullable String outerName,
        @Nullable String innerName, int access) {
      if (Objects.equals(this.internalName, name)) {
        this.hasInnerClassEntry = true;
        this.innerSimpleName = innerName == null ? "" : innerName;
      }
    }

    @Override
    public AnnotationVisitor visitAnnotation(String descriptor, boolean visible) {
      if (!visible) {
        return null;
      }
      if (PLUGIN_DESC.equals(descriptor)) {
        pluginType = Plugin.DEFAULT_TYPE;
        return new AnnotationVisitor(Opcodes.ASM7) {
          @Override
          public void visit(String name, Object value) {
            if ("type".equals(name) && value instanceof String) {
              pluginType = (String) value;
            }
          }
        };
      }
      if (NAME_DESC.equals(descriptor)) {
        return new AnnotationVisitor(Opcodes.ASM7) {
          @Override
          public void visit(String name, Object value) {
            if ("value".equals(name) && value instanceof String) {
              nameAnnotation = (String) value;
            }
          }
        };
      }
      if (CATEGORY_DESC.equals(descriptor)) {
        return new AnnotationVisitor(Opcodes.ASM7) {
          @Override
          public void visit(String name, Object value) {
            if ("value".equals(name) && value instanceof String) {
              categoryAnnotation = (String) value;
            }
          }
        };
      }
      if (DESCRIPTION_DESC.equals(descriptor)) {
        descriptionAnnotation = "";
        return new AnnotationVisitor(Opcodes.ASM7) {
          @Override
          public void visit(String name, Object value) {
            if ("value".equals(name) && value instanceof String) {
              descriptionAnnotation = (String) value;
            }
          }
        };
      }
      if (REQUIREMENTS_DESC.equals(descriptor)) {
        List<String> datasetTypes = new ArrayList<>();
        List<String> capabilities = new ArrayList<>();
        return new AnnotationVisitor(Opcodes.ASM7) {
          @Override
          public AnnotationVisitor visitArray(String name) {
            if ("datasetTypes".equals(name)) {
              return stringArrayVisitor(datasetTypes);
            }
            if ("capabilities".equals(name)) {
              return stringArrayVisitor(capabilities);
            }
            return null;
          }

          @Override
          public void visitEnd() {
            requirementsAnnotation = new RequirementsInfo(datasetTypes, capabilities);
          }
        };
      }
      if (METADATA_DESC.equals(descriptor)) {
        List<String> tags = new ArrayList<>();
        Map<String, String> properties = new LinkedHashMap<>();
        return new AnnotationVisitor(Opcodes.ASM7) {
          @Override
          public AnnotationVisitor visitArray(String name) {
            if ("tags".equals(name)) {
              return stringArrayVisitor(tags);
            }
            if ("properties".equals(name)) {
              return new AnnotationVisitor(Opcodes.ASM7) {
                @Override
                public AnnotationVisitor visitAnnotation(String arrName, String propDesc) {
                  if (!METADATA_PROPERTY_DESC.equals(propDesc)) {
                    return null;
                  }
                  String[] kv = new String[2];
                  return new AnnotationVisitor(Opcodes.ASM7) {
                    @Override
                    public void visit(String attrName, Object value) {
                      if ("key".equals(attrName) && value instanceof String) {
                        kv[0] = (String) value;
                      } else if ("value".equals(attrName) && value instanceof String) {
                        kv[1] = (String) value;
                      }
                    }

                    @Override
                    public void visitEnd() {
                      if (kv[0] != null && kv[1] != null) {
                        properties.put(kv[0], kv[1]);
                      }
                    }
                  };
                }
              };
            }
            return null;
          }

          @Override
          public void visitEnd() {
            metadataAnnotation = new MetadataInfo(tags, properties);
          }
        };
      }
      if (NULLABLE_DESC.equals(descriptor)) {
        nullableAnnotation = true;
      } else if (NONNULL_DESC.equals(descriptor)) {
        nonnullAnnotation = true;
      }
      // Deliberately ignore all unknown annotations so user-defined annotation/enum types are
      // never resolved or initialized.
      return null;
    }

    @Override
    public FieldVisitor visitField(int access, String name, String descriptor,
        @Nullable String signature, @Nullable Object value) {
      if ((access & Opcodes.ACC_ENUM) != 0) {
        enumConstants.add(name);
      }
      GenericType fieldType = signature != null
          ? parseTypeSignature(signature) : GenericType.fromDescriptor(descriptor);
      String[] nameVal = new String[1];
      String[] descVal = new String[1];
      boolean[] flags = new boolean[2]; // [0] = macro, [1] = nullable
      return new FieldVisitor(Opcodes.ASM7) {
        @Override
        public AnnotationVisitor visitAnnotation(String desc, boolean visible) {
          if (!visible) {
            return null;
          }
          if (NAME_DESC.equals(desc)) {
            return new AnnotationVisitor(Opcodes.ASM7) {
              @Override
              public void visit(String attrName, Object attrVal) {
                if ("value".equals(attrName) && attrVal instanceof String) {
                  nameVal[0] = (String) attrVal;
                }
              }
            };
          }
          if (DESCRIPTION_DESC.equals(desc)) {
            descVal[0] = "";
            return new AnnotationVisitor(Opcodes.ASM7) {
              @Override
              public void visit(String attrName, Object attrVal) {
                if ("value".equals(attrName) && attrVal instanceof String) {
                  descVal[0] = (String) attrVal;
                }
              }
            };
          }
          if (MACRO_DESC.equals(desc)) {
            flags[0] = true;
            return null;
          }
          if (Type.getType(desc).getClassName().endsWith(".Nullable")) {
            flags[1] = true;
          }
          return null;
        }

        @Override
        public void visitEnd() {
          fields.add(new FieldInfo(access, name, fieldType, nameVal[0], descVal[0],
              flags[0], flags[1]));
        }
      };
    }

    @Override
    public MethodVisitor visitMethod(int access, String name, String descriptor,
        @Nullable String signature, @Nullable String[] exceptions) {
      if ("<init>".equals(name) && "()V".equals(descriptor)
          && (access & Opcodes.ACC_PUBLIC) != 0) {
        publicNoArgConstructor = true;
      }
      if ((this.access & Opcodes.ACC_INTERFACE) != 0
          && (access & Opcodes.ACC_PUBLIC) != 0
          && (access & Opcodes.ACC_STATIC) == 0
          && (access & Opcodes.ACC_SYNTHETIC) == 0
          && descriptor.startsWith("()")) {
        GenericType returnType = signature != null
            ? parseMethodReturnTypeSignature(signature)
            : GenericType.fromDescriptor(Type.getReturnType(descriptor).getDescriptor());
        getterMethods.add(new MethodInfo(access, name, returnType));
      }
      return null;
    }

    ClassInfo build() {
      String simpleName;
      if (hasInnerClassEntry) {
        simpleName = innerSimpleName;
      } else {
        int idx = internalName.lastIndexOf('/');
        simpleName = idx < 0 ? internalName : internalName.substring(idx + 1);
      }
      return new ClassInfo(access, internalName, simpleName, superInternalName,
          interfaceInternalNames, typeParameters, superClassType, interfaceTypes,
          publicNoArgConstructor, fields, getterMethods, enumConstants, definingClassLoader,
          pluginType, nameAnnotation, categoryAnnotation, descriptionAnnotation,
          requirementsAnnotation, metadataAnnotation, nullableAnnotation, nonnullAnnotation);
    }

    private static AnnotationVisitor stringArrayVisitor(List<String> target) {
      return new AnnotationVisitor(Opcodes.ASM7) {
        @Override
        public void visit(String name, Object value) {
          if (value instanceof String) {
            target.add((String) value);
          }
        }
      };
    }
  }
}
