/*
 * Copyright © 2015-2026 Cask Data, Inc.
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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import io.cdap.cdap.api.Config;
import io.cdap.cdap.api.app.Application;
import io.cdap.cdap.api.artifact.ApplicationClass;
import io.cdap.cdap.api.artifact.ArtifactClasses;
import io.cdap.cdap.api.artifact.ArtifactId;
import io.cdap.cdap.api.artifact.CloseableClassLoader;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.data.schema.UnsupportedTypeException;
import io.cdap.cdap.api.metadata.MetadataEntity;
import io.cdap.cdap.api.metadata.MetadataScope;
import io.cdap.cdap.api.plugin.PluginClass;
import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.cdap.api.plugin.PluginPropertyField;
import io.cdap.cdap.api.plugin.Requirements;
import io.cdap.cdap.app.program.ManifestFields;
import io.cdap.cdap.common.InvalidArtifactException;
import io.cdap.cdap.common.InvalidMetadataException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.id.Id;
import io.cdap.cdap.common.io.Locations;
import io.cdap.cdap.common.lang.jar.BundleJarUtil;
import io.cdap.cdap.common.lang.jar.ClassLoaderFolder;
import io.cdap.cdap.common.utils.DirUtils;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.BoundType;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.ClassInfo;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.FieldInfo;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.GenericType;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.MetadataInfo;
import io.cdap.cdap.internal.app.runtime.artifact.ArtifactBytecodeInspector.RequirementsInfo;
import io.cdap.cdap.internal.app.runtime.plugin.PluginClassLoader;
import io.cdap.cdap.internal.app.runtime.plugin.PluginInstantiator;
import io.cdap.cdap.metadata.MetadataValidator;
import io.cdap.cdap.proto.id.PluginId;
import io.cdap.cdap.security.impersonation.EntityImpersonator;
import io.cdap.cdap.security.impersonation.Impersonator;
import io.cdap.cdap.spi.metadata.MetadataMutation;
import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.zip.ZipEntry;
import java.util.zip.ZipException;
import javax.annotation.Nullable;
import org.apache.twill.filesystem.Location;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Inspects a jar file to determine metadata about the artifact using static bytecode analysis so
 * that untrusted user classes are never loaded or initialized in the JVM.
 */
final class DefaultArtifactInspector implements ArtifactInspector {

  private static final Logger LOG = LoggerFactory.getLogger(DefaultArtifactInspector.class);

  private static final String APPLICATION_INTERNAL_NAME =
      Application.class.getName().replace('.', '/');
  private static final String CONFIG_INTERNAL_NAME =
      Config.class.getName().replace('.', '/');
  private static final String PLUGIN_CONFIG_INTERNAL_NAME =
      PluginConfig.class.getName().replace('.', '/');
  private static final String OBJECT_INTERNAL_NAME = "java/lang/Object";
  private static final GenericType.ClassType CONFIG_TYPE =
      GenericType.ClassType.raw(CONFIG_INTERNAL_NAME);

  private static final Map<String, String> BOXED_PRIMITIVE_NAMES =
      ImmutableMap.<String, String>builder()
          .put("java/lang/Boolean", "boolean")
          .put("java/lang/Byte", "byte")
          .put("java/lang/Character", "char")
          .put("java/lang/Double", "double")
          .put("java/lang/Float", "float")
          .put("java/lang/Integer", "int")
          .put("java/lang/Long", "long")
          .put("java/lang/Short", "short")
          .put("java/lang/Void", "void")
          .build();

  private final CConfiguration cConf;
  private final ArtifactClassLoaderFactory artifactClassLoaderFactory;
  private final MetadataValidator metadataValidator;
  private final Impersonator impersonator;

  DefaultArtifactInspector(CConfiguration cConf,
      ArtifactClassLoaderFactory artifactClassLoaderFactory,
      Impersonator impersonator) {
    this.cConf = cConf;
    this.artifactClassLoaderFactory = artifactClassLoaderFactory;
    this.metadataValidator = new MetadataValidator(cConf);
    this.impersonator = impersonator;
  }

  /**
   * Inspect the given artifact to determine the classes contained in the artifact.
   *
   * @param artifactId the id of the artifact to inspect
   * @param artifactFile the artifact file
   * @param parentDescriptor {@link ArtifactDescriptor} of parent and grandparent (if any)
   *     artifacts.
   * @param additionalPlugins Additional plugin classes
   * @return metadata about the classes contained in the artifact
   * @throws IOException if there was an exception opening the jar file
   * @throws InvalidArtifactException if the artifact is invalid. For example, if the
   *     application main class is not actually an Application.
   */
  @Override
  public ArtifactClassesWithMetadata inspectArtifact(Id.Artifact artifactId, File artifactFile,
      List<ArtifactDescriptor> parentDescriptor,
      Set<PluginClass> additionalPlugins)
      throws IOException, InvalidArtifactException {
    Path tmpDir = Paths.get(cConf.get(Constants.CFG_LOCAL_DATA_DIR),
        cConf.get(Constants.AppFabric.TEMP_DIR)).toAbsolutePath();
    Files.createDirectories(tmpDir);
    Location artifactLocation = Locations.toLocation(artifactFile);

    EntityImpersonator entityImpersonator = new EntityImpersonator(artifactId.toEntityId(),
        impersonator);

    Path stageDir = Files.createTempDirectory(tmpDir, artifactFile.getName());
    ArtifactBytecodeInspector bytecodeInspector = new ArtifactBytecodeInspector();
    try (
        ClassLoaderFolder clFolder = BundleJarUtil.prepareClassLoaderFolder(
            artifactLocation,
            () -> Files.createTempDirectory(stageDir, "unpacked-").toFile());
        CloseableClassLoader parentClassLoader = createParentClassLoader(parentDescriptor,
            entityImpersonator);
        CloseableClassLoader artifactClassLoader = artifactClassLoaderFactory.createClassLoader(
            clFolder.getDir());
        PluginInstantiator pluginInstantiator =
            new PluginInstantiator(cConf,
                parentClassLoader == null ? artifactClassLoader : parentClassLoader,
                Files.createTempDirectory(stageDir, "plugins-").toFile(),
                parentClassLoader != null)) {
      pluginInstantiator.addArtifact(artifactLocation, artifactId.toArtifactId());
      ArtifactClasses.Builder builder = inspectApplications(artifactId, ArtifactClasses.builder(),
          artifactLocation, artifactClassLoader, bytecodeInspector);
      List<MetadataMutation> mutations = new ArrayList<>();
      inspectPlugins(builder, artifactFile, artifactId.toEntityId(), pluginInstantiator,
          additionalPlugins, mutations, bytecodeInspector);
      return new ArtifactClassesWithMetadata(builder.build(), mutations);
    } catch (EOFException | ZipException e) {
      throw new InvalidArtifactException("Artifact " + artifactId + " is not a valid zip file.", e);
    } finally {
      try {
        DirUtils.deleteDirectoryContents(stageDir.toFile());
      } catch (IOException e) {
        LOG.warn("Exception raised while deleting directory {}", stageDir, e);
      }
    }
  }

  /**
   * Create a parent classloader (potentially multi-level classloader) based on the list of parent
   * artifacts provided. The multi-level classloader will be constructed based the order of
   * artifacts in the list (e.g. lower level classloader from artifacts in the front of the list and
   * high leveler classloader from those towards the end)
   *
   * @param parentArtifacts list of parent artifacts to create the classloader from
   * @throws IOException if there was some error reading from the store
   */
  @Nullable
  private CloseableClassLoader createParentClassLoader(List<ArtifactDescriptor> parentArtifacts,
      EntityImpersonator entityImpersonator)
      throws IOException {
    List<Location> parentLocations = new ArrayList<>();
    for (ArtifactDescriptor descriptor : parentArtifacts) {
      parentLocations.add(descriptor.getLocation());
    }
    if (parentLocations.isEmpty()) {
      return null;
    }
    return artifactClassLoaderFactory.createClassLoader(parentLocations.iterator(),
        entityImpersonator);
  }

  private ArtifactClasses.Builder inspectApplications(Id.Artifact artifactId,
      ArtifactClasses.Builder builder,
      Location artifactLocation,
      ClassLoader artifactClassLoader,
      ArtifactBytecodeInspector bytecodeInspector) throws IOException,
      InvalidArtifactException {

    // right now we force users to include the application main class as an attribute in their manifest,
    // which forces them to have a single application class.
    // in the future, we may want to let users do this or maybe specify a list of classes or
    // a package that will be searched for applications, to allow multiple applications in a single artifact.
    String mainClassName;
    try {
      Manifest manifest = BundleJarUtil.getManifest(artifactLocation);
      if (manifest == null) {
        return builder;
      }
      Attributes manifestAttributes = manifest.getMainAttributes();
      if (manifestAttributes == null) {
        return builder;
      }
      mainClassName = manifestAttributes.getValue(ManifestFields.MAIN_CLASS);
    } catch (ZipException e) {
      throw new InvalidArtifactException(String.format(
          "Couldn't unzip artifact %s, please check it is a valid jar file.", artifactId), e);
    }

    if (mainClassName == null) {
      return builder;
    }

    try {
      ClassInfo mainClassInfo = bytecodeInspector.resolveClass(artifactClassLoader, mainClassName);
      if (!bytecodeInspector.isAssignableFrom(APPLICATION_INTERNAL_NAME, mainClassInfo)) {
        // we don't want to error here, just don't record an application class.
        // possible for 3rd party plugin artifacts to have the main class set
        return builder;
      }

      // If it's application assignable class, then ensure it has a public no-arg constructor
      if (!mainClassInfo.hasPublicNoArgConstructor()) {
        throw new InvalidArtifactException(String.format(
            "Application class %s in artifact %s must have a public no-arg constructor.",
            mainClassName, artifactId));
      }

      GenericType configType;
      // if the user parameterized their application, like 'xyz extends Application<T>',
      // we can deserialize the config into that object. Otherwise it'll just be a Config
      try {
        configType = resolveApplicationConfigType(bytecodeInspector, mainClassInfo);
      } catch (IOException e) {
        throw e;
      } catch (Exception e) {
        throw new InvalidArtifactException(String.format(
            "Could not resolve config type for Application class %s in artifact %s. "
                + "The type must extend Config and cannot be parameterized.", mainClassName,
            artifactId));
      }

      boolean isBaseConfig = configType instanceof GenericType.ClassType
          && CONFIG_INTERNAL_NAME.equals(((GenericType.ClassType) configType).getInternalName());
      Schema configSchema = isBaseConfig ? null
          : new BytecodeSchemaGenerator(bytecodeInspector, false)
              .generate(configType, mainClassInfo.getDefiningClassLoader());
      builder.addApp(new ApplicationClass(mainClassName, "", configSchema,
          getArtifactRequirements(mainClassInfo)));
    } catch (ClassNotFoundException e) {
      throw new InvalidArtifactException(String.format(
          "Could not find Application main class %s in artifact %s.", mainClassName, artifactId));
    } catch (LinkageError e) {
      throw createLinkageErrorException(mainClassName, artifactId, e);
    } catch (SecurityException e) {
      throw new InvalidArtifactException(String.format(
          "Class %s in artifact %s is in a prohibited package: %s", mainClassName, artifactId,
          e.getMessage()), e);
    } catch (UnsupportedTypeException e) {
      throw new InvalidArtifactException(String.format(
          "Config for Application %s in artifact %s has an unsupported schema. "
              + "The type must extend Config and cannot be parameterized.", mainClassName,
          artifactId));
    }

    return builder;
  }

  private GenericType resolveApplicationConfigType(ArtifactBytecodeInspector bytecodeInspector,
      ClassInfo mainClassInfo) throws IOException {
    BoundType appType = bytecodeInspector.resolveSupertype(
        bytecodeInspector.createRootBoundType(mainClassInfo), APPLICATION_INTERNAL_NAME);
    if (appType == null) {
      throw new IllegalArgumentException(
          "The given class : " + mainClassInfo.getClassName()
              + " is not supported. Type must be a child class of Application");
    }
    GenericType configType = appType.getTypeArgument(0);
    if (configType == null) {
      return CONFIG_TYPE;
    }
    if (configType.isResolved()) {
      if (configType instanceof GenericType.ClassType) {
        GenericType.ClassType classType = (GenericType.ClassType) configType;
        ClassLoader loader = classType.getOriginClassLoader() != null
            ? classType.getOriginClassLoader() : mainClassInfo.getDefiningClassLoader();
        ClassInfo configClassInfo =
            bytecodeInspector.resolveClassOrLinkageError(loader, classType.getInternalName());
        if (bytecodeInspector.isAssignableFrom(CONFIG_INTERNAL_NAME, configClassInfo)) {
          return configType;
        }
      }
      return CONFIG_TYPE;
    }

    GenericType rawType = configType.getErasure();
    if (!(rawType instanceof GenericType.ClassType)
        || !CONFIG_INTERNAL_NAME.equals(((GenericType.ClassType) rawType).getInternalName())) {
      throw new IllegalArgumentException(
          "Application config type " + configType + " not supported. "
              + "Type must extend Config and cannot be parameterized.");
    }
    return CONFIG_TYPE;
  }

  /**
   * Inspects the plugin file and extracts plugin classes information.
   */
  private void inspectPlugins(ArtifactClasses.Builder builder, File artifactFile,
      io.cdap.cdap.proto.id.ArtifactId artifactId, PluginInstantiator pluginInstantiator,
      Set<PluginClass> additionalPlugins, List<MetadataMutation> mutations,
      ArtifactBytecodeInspector bytecodeInspector)
      throws IOException, InvalidArtifactException {
    ArtifactId artifact = artifactId.toApiArtifactId();
    PluginClassLoader pluginClassLoader = pluginInstantiator.getArtifactClassLoader(artifact);
    inspectAdditionalPlugins(artifact, additionalPlugins, pluginClassLoader, bytecodeInspector);

    // See if there are export packages. Plugins should be in those packages
    Set<String> exportPackages = getExportPackages(artifactFile);
    if (exportPackages.isEmpty()) {
      return;
    }

    try {
      for (ClassInfo classInfo : getPluginClasses(exportPackages, pluginClassLoader,
          bytecodeInspector)) {
        String pluginType = classInfo.getPluginType();
        if (pluginType == null) {
          continue;
        }
        Map<String, PluginPropertyField> pluginProperties = Maps.newHashMap();
        try {
          String configField = getProperties(bytecodeInspector, classInfo, pluginProperties);
          String pluginName = getPluginName(classInfo);
          PluginId pluginId = new PluginId(artifactId.getNamespace(), artifactId.getArtifact(),
              artifactId.getVersion(), pluginName, pluginType);
          MetadataMutation mutation = getMetadataMutation(pluginId, classInfo);
          if (mutation != null) {
            mutations.add(mutation);
          }
          PluginClass pluginClass = PluginClass.builder()
              .setName(pluginName)
              .setType(pluginType)
              .setCategory(getPluginCategory(classInfo))
              .setClassName(classInfo.getClassName())
              .setConfigFieldName(configField)
              .setProperties(pluginProperties)
              .setRequirements(getArtifactRequirements(classInfo))
              .setDescription(getPluginDescription(classInfo))
              .build();
          builder.addPlugin(pluginClass);
        } catch (UnsupportedTypeException e) {
          LOG.warn("Plugin configuration type not supported. Plugin ignored. {}",
              classInfo.getClassName(), e);
        }
      }
    } catch (Throwable t) {
      throw new InvalidArtifactException(String.format(
          "Class could not be found while inspecting artifact for plugins. "
              + "Please check dependencies are available, and that the correct parent artifact was specified. "

              + "Error class: %s, message: %s.", t.getClass(), t.getMessage()), t);
    }
  }

  private void inspectAdditionalPlugins(ArtifactId artifactId, Set<PluginClass> additionalPlugins,
      ClassLoader pluginClassLoader, ArtifactBytecodeInspector bytecodeInspector)
      throws IOException, InvalidArtifactException {
    if (additionalPlugins != null) {
      for (PluginClass pluginClass : additionalPlugins) {
        try {
          // Make sure additional plugin classes exist and have a valid class hierarchy without
          // loading or initializing them in the JVM.
          bytecodeInspector.resolveClass(pluginClassLoader, pluginClass.getClassName());
        } catch (ClassNotFoundException e) {
          throw new InvalidArtifactException(
              String.format("Artifact %s with version %s and scope %s does not have class %s.",
                  artifactId.getName(), artifactId.getVersion(), artifactId.getScope().name(),
                  pluginClass.getClassName()), e);
        } catch (LinkageError e) {
          throw createLinkageErrorException(pluginClass.getClassName(),
              String.format("%s with version %s and scope %s", artifactId.getName(),
                  artifactId.getVersion(), artifactId.getScope().name()), e);
        } catch (SecurityException e) {
          throw new InvalidArtifactException(String.format(
              "Class %s in artifact %s with version %s and scope %s is in a prohibited package: %s",
              pluginClass.getClassName(), artifactId.getName(), artifactId.getVersion(),
              artifactId.getScope().name(), e.getMessage()), e);
        }
      }
    }
  }

  /**
   * Creates an {@link InvalidArtifactException} for a class in the artifact that cannot be loaded
   * because of a {@link LinkageError}, such as an {@link UnsupportedClassVersionError} when the
   * class was compiled for a newer Java version than the one CDAP runs on, or a
   * {@link NoClassDefFoundError} when a class it depends on is missing.
   */
  private static InvalidArtifactException createLinkageErrorException(String className,
      Object artifact, LinkageError error) {
    String hint;
    if (error instanceof UnsupportedClassVersionError) {
      hint = String.format("The artifact must be compiled for Java %s or lower, which is the Java "
          + "version CDAP runs on.", System.getProperty("java.specification.version"));
    } else {
      hint = "Please check that its dependencies are available, and that the correct parent "
          + "artifact was specified.";
    }
    return new InvalidArtifactException(String.format(
        "Class %s in artifact %s could not be loaded: %s. %s", className, artifact, error, hint),
        error);
  }

  /**
   * Returns the set of package names that are declared in "Export-Package" in the jar file
   * Manifest.
   */
  private Set<String> getExportPackages(File file) throws IOException {
    try (JarFile jarFile = new JarFile(file)) {
      return ManifestFields.getExportPackages(jarFile.getManifest());
    }
  }

  /**
   * Returns a list of parsed {@link ClassInfo} for classes under the given package names that are
   * annotated with {@link io.cdap.cdap.api.annotation.Plugin} and have valid class hierarchies.
   */
  private List<ClassInfo> getPluginClasses(Collection<String> packages,
      PluginClassLoader pluginClassLoader, ArtifactBytecodeInspector bytecodeInspector)
      throws IOException {
    Predicate<String> nameCheckPredicate = getClassNameCheckPredicate(packages);
    List<ClassInfo> pluginClasses = new ArrayList<>();
    try (JarFile jarFile = new JarFile(pluginClassLoader.getTopLevelJar())) {
      List<String> candidateInternalNames = jarFile
          .stream()
          .filter(entry -> !entry.isDirectory())
          .map(ZipEntry::getName)
          .filter(nameCheckPredicate)
          .map(fileName -> fileName.substring(0, fileName.length() - ".class".length()))
          .collect(Collectors.toList());

      for (String internalName : candidateInternalNames) {
        ClassInfo classInfo;
        try {
          classInfo = bytecodeInspector.readSingleClass(pluginClassLoader, internalName);
        } catch (ClassNotFoundException e) {
          continue;
        }
        if (!classInfo.isPlugin()) {
          continue;
        }
        bytecodeInspector.resolveHierarchy(classInfo);
        pluginClasses.add(classInfo);
      }
    }
    return pluginClasses;
  }

  /**
   * Given list of packages produces a predicate that can check if a given jar file name is a class
   * within one of the packages (but not subpackages).
   *
   * @param packages list to packages class must belong to
   * @return a predicate that would tell if class file belong to one of package names
   */
  @VisibleForTesting
  static Predicate<String> getClassNameCheckPredicate(Collection<String> packages) {
    return Pattern.compile(
        packages
            .stream()
            .map(p -> Pattern.quote(p.replace('.', '/')) + "/[^/]+[.]class")
            .collect(Collectors.joining("|", "^(?:", ")$"))
    ).asPredicate();
  }

  /**
   * Extracts and returns name of the plugin.
   */
  private String getPluginName(ClassInfo classInfo) {
    String name = classInfo.getNameAnnotation();
    return name == null || name.isEmpty() ? classInfo.getClassName() : name;
  }

  @Nullable
  private String getPluginCategory(ClassInfo classInfo) {
    String category = classInfo.getCategoryAnnotation();
    return category == null || category.isEmpty() ? null : category;
  }

  /**
   * Get all the {@link io.cdap.cdap.api.annotation.Requirements} specified by a plugin as {@link
   * Requirements}. The requirements are case insensitive and always represented in lowercase.
   *
   * @param cls the plugin class whose requirement needs to be found
   * @return {@link Requirements} containing the requirements specified by the plugin (in
   *     lowercase). If the plugin does not specify any {@link io.cdap.cdap.api.annotation.Requirements}
   *     then the {@link Requirements} will be empty.
   */
  @VisibleForTesting
  Requirements getArtifactRequirements(Class<?> cls) {
    ArtifactBytecodeInspector inspector = new ArtifactBytecodeInspector();
    try {
      ClassInfo classInfo = inspector.readSingleClass(
          cls.getClassLoader(), cls.getName().replace('.', '/'));
      return getArtifactRequirements(classInfo);
    } catch (IOException | ClassNotFoundException e) {
      throw Throwables.propagate(e);
    }
  }

  private Requirements getArtifactRequirements(ClassInfo classInfo) {
    RequirementsInfo annotation = classInfo.getRequirementsAnnotation();
    if (annotation == null) {
      return Requirements.EMPTY;
    }
    return new Requirements(getAnnotationValues(annotation.getDatasetTypes()),
        getAnnotationValues(annotation.getCapabilities()));
  }

  private Set<String> getAnnotationValues(Collection<String> field) {
    return field.stream().filter(Objects::nonNull).map(String::trim).map(String::toLowerCase)
        .filter(s -> !s.isEmpty()).collect(Collectors.toSet());
  }

  /**
   * Returns description for the plugin.
   */
  private String getPluginDescription(ClassInfo classInfo) {
    String description = classInfo.getDescriptionAnnotation();
    return description == null ? "" : description;
  }

  /**
   * Returns the metadata mutation for this plugin.
   * return {@code null} if no metadata annotation is there.
   */
  @Nullable
  private MetadataMutation getMetadataMutation(PluginId pluginId, ClassInfo classInfo)
      throws InvalidMetadataException {
    MetadataInfo annotation = classInfo.getMetadataAnnotation();
    if (annotation == null) {
      return null;
    }

    Set<String> tags = new HashSet<>(annotation.getTags());
    Map<String, String> properties = new HashMap<>(annotation.getProperties());

    // if both tags and properties are empty, this means no actual metadata will need to be created
    if (tags.isEmpty() && properties.isEmpty()) {
      return null;
    }
    MetadataEntity metadataEntity = pluginId.toMetadataEntity();
    // validate the tags and properties
    metadataValidator.validateTags(metadataEntity, tags);
    metadataValidator.validateProperties(metadataEntity, properties);
    return new MetadataMutation.Create(metadataEntity,
        new io.cdap.cdap.spi.metadata.Metadata(MetadataScope.SYSTEM, tags, properties),
        MetadataMutation.Create.CREATE_DIRECTIVES);
  }

  /**
   * Gets all config properties for the given plugin.
   *
   * @return the name of the config field in the plugin class or {@code null} if the plugin doesn't
   *     have a config field
   */
  @Nullable
  private String getProperties(ArtifactBytecodeInspector bytecodeInspector,
      ClassInfo pluginClassInfo,
      Map<String, PluginPropertyField> result) throws UnsupportedTypeException, IOException {
    // Get the config field
    for (BoundType type : bytecodeInspector.getClassHierarchy(
        bytecodeInspector.createRootBoundType(pluginClassInfo))) {
      for (FieldInfo field : type.getClassInfo().getFields()) {
        GenericType fieldType = bytecodeInspector.resolveType(type, field.getType());
        GenericType erasedType = fieldType.getErasure();
        if (erasedType instanceof GenericType.ClassType) {
          GenericType.ClassType rawClassType = (GenericType.ClassType) erasedType;
          ClassLoader fieldLoader = rawClassType.getOriginClassLoader() != null
              ? rawClassType.getOriginClassLoader() : type.getClassInfo().getDefiningClassLoader();
          ClassInfo fieldClassInfo = bytecodeInspector.resolveClassOrLinkageError(
              fieldLoader, rawClassType.getInternalName());
          if (bytecodeInspector.isAssignableFrom(PLUGIN_CONFIG_INTERNAL_NAME, fieldClassInfo)) {
            BoundType configBound = fieldType instanceof GenericType.ClassType
                ? bytecodeInspector.createBoundType((GenericType.ClassType) fieldType, fieldLoader)
                : bytecodeInspector.createRootBoundType(fieldClassInfo);
            // Pick up all config properties
            inspectConfigField(bytecodeInspector, configBound, result, true);
            return field.getName();
          }
        }
      }
    }
    return null;
  }

  /**
   * Inspects the plugin config class and build up a map for {@link PluginPropertyField}.
   *
   * @param bytecodeInspector bytecode inspector for resolving class metadata
   * @param configType type of the config class
   * @param result map for storing the result
   * @param inspectNested boolean flag to inspect the config which is a {@link PluginConfig}
   * @throws UnsupportedTypeException if a field type in the config class is not supported
   */
  private void inspectConfigField(ArtifactBytecodeInspector bytecodeInspector,
      BoundType configType,
      Map<String, PluginPropertyField> result,
      boolean inspectNested) throws UnsupportedTypeException, IOException {
    for (BoundType type : bytecodeInspector.getClassHierarchy(configType)) {
      String internalName = type.getClassInfo().getInternalName();
      if (PLUGIN_CONFIG_INTERNAL_NAME.equals(internalName)
          || OBJECT_INTERNAL_NAME.equals(internalName)) {
        break;
      }

      for (FieldInfo field : type.getClassInfo().getFields()) {
        if (field.isTransient() || field.isStatic() || field.isSynthetic()) {
          continue;
        }

        Collection<PluginPropertyField> properties = createPluginProperties(
            bytecodeInspector, field, type, inspectNested);
        properties.forEach(pluginPropertyField -> {
          if (result.containsKey(pluginPropertyField.getName())) {
            throw new IllegalArgumentException(
                "Plugin config with name " + pluginPropertyField.getName()
                    + " already defined in " + configType.getClassInfo().getClassName());
          }
          result.put(pluginPropertyField.getName(), pluginPropertyField);
        });
      }
    }
  }

  /**
   * Creates a collection of {@link PluginPropertyField} based on the given field.
   */
  private Collection<PluginPropertyField> createPluginProperties(
      ArtifactBytecodeInspector bytecodeInspector,
      FieldInfo field, BoundType resolvingType, boolean inspectNested)
      throws UnsupportedTypeException, IOException {
    GenericType fieldType = bytecodeInspector.resolveType(resolvingType, field.getType());
    GenericType erasedType = fieldType.getErasure();

    String name = field.getNameAnnotation() == null ? field.getName() : field.getNameAnnotation();
    String description =
        field.getDescriptionAnnotation() == null ? "" : field.getDescriptionAnnotation();
    boolean macroSupported = field.hasMacroAnnotation();

    if (erasedType instanceof GenericType.PrimitiveType) {
      return Collections.singleton(new PluginPropertyField(name, description,
          ((GenericType.PrimitiveType) erasedType).getName(), true, macroSupported));
    }

    boolean required = !field.hasNullableAnnotation();
    Map<String, PluginPropertyField> properties = new HashMap<>();
    String typeName;

    if (erasedType instanceof GenericType.ClassType) {
      GenericType.ClassType rawClassType = (GenericType.ClassType) erasedType;
      String rawInternalName = rawClassType.getInternalName();
      String unwrappedPrimitive = BOXED_PRIMITIVE_NAMES.get(rawInternalName);
      if (unwrappedPrimitive != null) {
        typeName = unwrappedPrimitive;
      } else {
        ClassLoader fieldLoader = rawClassType.getOriginClassLoader() != null
            ? rawClassType.getOriginClassLoader()
            : resolvingType.getClassInfo().getDefiningClassLoader();
        ClassInfo rawClassInfo = bytecodeInspector.resolveClassOrLinkageError(
            fieldLoader, rawInternalName);
        if (bytecodeInspector.isAssignableFrom(PLUGIN_CONFIG_INTERNAL_NAME, rawClassInfo)) {
          if (!inspectNested) {
            throw new IllegalArgumentException("Plugin config with name " + name
                + " is a subclass of PluginGroupConfig and can "
                + "only be defined within PluginConfig.");
          }
          BoundType nestedBound = fieldType instanceof GenericType.ClassType
              ? bytecodeInspector.createBoundType((GenericType.ClassType) fieldType, fieldLoader)
              : bytecodeInspector.createRootBoundType(rawClassInfo);
          // don't inspect if the field is already nested
          inspectConfigField(bytecodeInspector, nestedBound, properties, false);
        }
        typeName = rawClassInfo.getSimpleName().toLowerCase();
      }
    } else if (erasedType instanceof GenericType.ArrayType) {
      typeName = resolveArraySimpleName(bytecodeInspector, (GenericType.ArrayType) erasedType,
          resolvingType.getClassInfo().getDefiningClassLoader()).toLowerCase();
    } else {
      typeName = "object";
    }

    PluginPropertyField curField = new PluginPropertyField(name, description,
        typeName, required, macroSupported, false,
        new HashSet<>(properties.keySet()));
    properties.put(name, curField);
    return properties.values();
  }

  private String resolveArraySimpleName(ArtifactBytecodeInspector bytecodeInspector,
      GenericType.ArrayType arrayType, ClassLoader fallbackLoader) throws IOException {
    StringBuilder brackets = new StringBuilder();
    GenericType component = arrayType;
    while (component instanceof GenericType.ArrayType) {
      brackets.append("[]");
      component = ((GenericType.ArrayType) component).getComponentType();
    }
    String baseName;
    if (component instanceof GenericType.PrimitiveType) {
      baseName = ((GenericType.PrimitiveType) component).getName();
    } else if (component instanceof GenericType.ClassType) {
      GenericType.ClassType classType = (GenericType.ClassType) component;
      ClassLoader loader = classType.getOriginClassLoader() != null
          ? classType.getOriginClassLoader() : fallbackLoader;
      ClassInfo componentInfo = bytecodeInspector.resolveClassOrLinkageError(
          loader, classType.getInternalName());
      baseName = componentInfo.getSimpleName();
    } else {
      baseName = "Object";
    }
    return baseName + brackets;
  }
}
