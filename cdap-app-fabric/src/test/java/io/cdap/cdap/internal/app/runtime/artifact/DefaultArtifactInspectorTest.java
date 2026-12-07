/*
 * Copyright © 2015-2017 Cask Data, Inc.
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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.ByteStreams;
import io.cdap.cdap.api.Config;
import io.cdap.cdap.api.annotation.Description;
import io.cdap.cdap.api.annotation.Macro;
import io.cdap.cdap.api.annotation.Name;
import io.cdap.cdap.api.annotation.Plugin;
import io.cdap.cdap.api.app.AbstractApplication;
import io.cdap.cdap.api.artifact.ApplicationClass;
import io.cdap.cdap.api.artifact.ArtifactClasses;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.dataset.lib.KeyValueTable;
import io.cdap.cdap.api.dataset.table.Table;
import io.cdap.cdap.api.plugin.PluginClass;
import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.cdap.api.plugin.PluginPropertyField;
import io.cdap.cdap.api.plugin.Requirements;
import io.cdap.cdap.app.program.ManifestFields;
import io.cdap.cdap.common.InvalidArtifactException;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.id.Id;
import io.cdap.cdap.common.io.Locations;
import io.cdap.cdap.common.test.AppJarHelper;
import io.cdap.cdap.common.utils.DirUtils;
import io.cdap.cdap.internal.app.runtime.artifact.app.InvalidConfigApp;
import io.cdap.cdap.internal.app.runtime.artifact.app.inspection.InspectionApp;
import io.cdap.cdap.internal.app.runtime.artifact.plugin.nested.NestedConfigPlugin;
import io.cdap.cdap.internal.io.ReflectionSchemaGenerator;
import io.cdap.cdap.security.impersonation.DefaultImpersonator;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import javax.annotation.Nullable;
import org.apache.twill.filesystem.LocalLocationFactory;
import org.apache.twill.filesystem.Location;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.objectweb.asm.AnnotationVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.FieldVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

/**
 *
 */
public class DefaultArtifactInspectorTest {
  @ClassRule
  public static final TemporaryFolder TMP_FOLDER = new TemporaryFolder();

  private static ArtifactClassLoaderFactory classLoaderFactory;
  private static DefaultArtifactInspector artifactInspector;

  @BeforeClass
  public static void setup() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TMP_FOLDER.newFolder().getAbsolutePath());

    classLoaderFactory = new ArtifactClassLoaderFactory(cConf);
    artifactInspector = new DefaultArtifactInspector(cConf, classLoaderFactory,
                                                     new DefaultImpersonator(cConf, null));
  }

  @Test(expected = InvalidArtifactException.class)
  @Ignore
  // TODO: (CDAP-16919) Re-enable this test once schema mapping for Java Object is fixed.
  public void testInvalidConfigApp() throws Exception {
    Manifest manifest = new Manifest();
    File appFile =
      createJar(InvalidConfigApp.class, new File(TMP_FOLDER.newFolder(), "InvalidConfigApp-1.0.0.jar"), manifest);

    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "InvalidConfigApp", "1.0.0");
    Location artifactLocation = Locations.toLocation(appFile);
    List<ArtifactDescriptor> parentDescriptor = new ArrayList<>();
    parentDescriptor.add(new ArtifactDescriptor(artifactId.getNamespace().getId(),
                                                artifactId.toArtifactId(), artifactLocation));
    artifactInspector.inspectArtifact(artifactId, appFile, parentDescriptor, Collections.emptySet());
  }

  @Test
  public void testGetPluginRequirements() {
    // check that if a plugin does not specify requirement annotation then it has empty requirements
    Assert.assertTrue(artifactInspector.getArtifactRequirements(InspectionApp.AppPlugin.class).isEmpty());

    // check that if a plugin specify a requirement it is captured
    Assert.assertEquals(new Requirements(ImmutableSet.of(Table.TYPE)),
                        artifactInspector.getArtifactRequirements(InspectionApp.SingleRequirementPlugin.class));

    // check if a plugin specify a requirement annotation but it is empty the requirement captured is no requirement
    Assert
      .assertTrue(artifactInspector.getArtifactRequirements(InspectionApp.EmptyRequirementPlugin.class).isEmpty());

    // check if a plugin specify multiple requirement all of them are captured
    Assert.assertEquals(new Requirements(ImmutableSet.of(Table.TYPE, KeyValueTable.TYPE)),
                        artifactInspector.getArtifactRequirements(InspectionApp.MultipleRequirementsPlugin.class));

    // check if a plugin has specified empty string as requirement is captured as no requirements
    Assert.assertTrue(artifactInspector
                        .getArtifactRequirements(InspectionApp.SingleEmptyRequirementPlugin.class).isEmpty());

    // check if a plugin has specified empty string with a valid requirement only the valid requirement is captured
    Assert.assertEquals(new Requirements(ImmutableSet.of(Table.TYPE)),
                        artifactInspector
                          .getArtifactRequirements(InspectionApp.ValidAndEmptyRequirementsPlugin.class));

    // test that duplicate requirements are only stored once and the beginning and ending white spaces are trimmed
    Assert.assertEquals(new Requirements(ImmutableSet.of(Table.TYPE, "duplicate")),
                        artifactInspector.getArtifactRequirements(InspectionApp.DuplicateRequirementsPlugin.class));

    //Test that capabilities in the Requirements annotation is being captured
    Assert.assertEquals(new Requirements(ImmutableSet.of(), ImmutableSet.of("cdc")),
                        artifactInspector.getArtifactRequirements(InspectionApp.CapabilityPlugin.class));
    Assert.assertEquals(new Requirements(ImmutableSet.of(), ImmutableSet.of("cdc", "healthcare")),
                        artifactInspector.getArtifactRequirements(InspectionApp.MultipleCapabilityPlugin.class));
    Assert.assertEquals(new Requirements(ImmutableSet.of(Table.TYPE, "sometype"), ImmutableSet.of("cdc", "healthcare")),
                        artifactInspector.getArtifactRequirements(InspectionApp.DatasetAndCapabilityPlugin.class));
  }

  @Test
  public void inspectAppsAndPlugins() throws Exception {
    File appFile = getAppFile();
    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "InspectionApp", "1.0.0");
    Location artifactLocation = Locations.toLocation(appFile);
    List<ArtifactDescriptor> parentDescriptor = new ArrayList<>();
    parentDescriptor.add(new ArtifactDescriptor(artifactId.getNamespace().getId(),
                                                artifactId.toArtifactId(), artifactLocation));
    ArtifactClasses classes = artifactInspector.inspectArtifact(artifactId, appFile, parentDescriptor,
                                                                Collections.emptySet()).getArtifactClasses();

    // check app classes
    Set<ApplicationClass> expectedApps = ImmutableSet.of(new ApplicationClass(
      InspectionApp.class.getName(), "", new ReflectionSchemaGenerator(false).generate(InspectionApp.AConfig.class),
      new Requirements(Collections.emptySet(), Collections.singleton("cdc"))));
    Assert.assertEquals(expectedApps, classes.getApps());

    // check plugin classes
    PluginClass expectedPlugin =
      PluginClass.builder().setName(InspectionApp.PLUGIN_NAME).setType(InspectionApp.PLUGIN_TYPE)
        .setDescription(InspectionApp.PLUGIN_DESCRIPTION).setClassName(InspectionApp.AppPlugin.class.getName())
        .setConfigFieldName("pluginConf").setProperties(ImmutableMap.of(
        "y", new PluginPropertyField("y", "", "double", true, true),
        "isSomething", new PluginPropertyField("isSomething", "", "boolean", true, false))).build();

    PluginClass multipleRequirementPlugin = PluginClass.builder()
      .setName(InspectionApp.MULTIPLE_REQUIREMENTS_PLUGIN)
      .setType(InspectionApp.PLUGIN_TYPE)
      .setCategory(InspectionApp.PLUGIN_CATEGORY)
      .setClassName(InspectionApp.MultipleRequirementsPlugin.class.getName())
      .setConfigFieldName("pluginConf")
      .setProperties(ImmutableMap.of(
        "y", new PluginPropertyField("y", "", "double", true, true),
        "isSomething", new PluginPropertyField("isSomething", "", "boolean", true, false)))
      .setRequirements(new Requirements(ImmutableSet.of(Table.TYPE, KeyValueTable.TYPE)))
      .setDescription(InspectionApp.PLUGIN_DESCRIPTION)
      .build();
    Assert.assertTrue(classes.getPlugins().containsAll(ImmutableSet.of(expectedPlugin, multipleRequirementPlugin)));
  }

  @Test
  public void testInspectNestedConfigPlugin() throws Exception {
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(ManifestFields.EXPORT_PACKAGE, NestedConfigPlugin.class.getPackage().getName());
    File artifactFile = createJar(NestedConfigPlugin.class, new File(TMP_FOLDER.newFolder(), "NestedPlugin-1.0.0.jar"),
                                  manifest);
    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "NestedPlugin", "1.0.0");
    Location artifactLocation = Locations.toLocation(artifactFile);
    List<ArtifactDescriptor> parentDescriptor = new ArrayList<>();
    parentDescriptor.add(new ArtifactDescriptor(artifactId.getNamespace().getId(),
                                                artifactId.toArtifactId(), artifactLocation));
    ArtifactClasses classes = artifactInspector.inspectArtifact(artifactId, artifactFile, parentDescriptor,
                                                                Collections.emptySet()).getArtifactClasses();
    Set<PluginClass> plugins = classes.getPlugins();

    Map<String, PluginPropertyField> expectedFields = ImmutableMap.of(
      "X", new PluginPropertyField("X", "", "int", true, false),
      "Nested", new PluginPropertyField("Nested", "", "nestedconfig", true, true, false,
                                        ImmutableSet.of("Nested1", "Nested2")),
      "Nested1", new PluginPropertyField("Nested1", "", "string", true, true),
      "Nested2", new PluginPropertyField("Nested2", "", "string", true, true)
    );

    PluginClass expected = PluginClass.builder()
      .setName("nested").setType("dummy").setDescription("Nested config")
      .setClassName(NestedConfigPlugin.class.getName()).setConfigFieldName("config")
      .setProperties(expectedFields).build();

    Assert.assertEquals(Collections.singleton(expected), plugins);
  }

  @Test(expected = InvalidArtifactException.class)
  public void inspectAdditionaPluginClasses() throws Exception {
    File artifactFile = createJar(InspectionApp.class, new File(TMP_FOLDER.newFolder(), "InspectionApp-1.0.0.jar"),
                                  new Manifest());
    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "InspectionApp", "1.0.0");
    Location artifactLocation = Locations.toLocation(artifactFile);
    List<ArtifactDescriptor> parentDescriptor = new ArrayList<>();
    parentDescriptor.add(new ArtifactDescriptor(artifactId.getNamespace().getId(),
                                                artifactId.toArtifactId(), artifactLocation));
      // PluginClass contains a non existing classname that is not present in the artifact jar being used
      PluginClass pluginClass =
        PluginClass.builder().setName("plugin_name").setType("plugin_type")
          .setDescription("").setClassName("non-existing-class")
          .setConfigFieldName("pluginConf").setProperties(ImmutableMap.of()).build();
      // Inspects the jar and ensures that additional plugin classes can be loaded from the artifact jar
      artifactInspector.inspectArtifact(artifactId, artifactFile, parentDescriptor,
                                        ImmutableSet.of(pluginClass));
  }

  @Test
  public void testGetClassNameCheckPredicate() {
    Assert.assertTrue(DefaultArtifactInspector.getClassNameCheckPredicate(ImmutableList.of(
      "my.package"
    )).test("my/package/my.class"));
    Assert.assertTrue(DefaultArtifactInspector.getClassNameCheckPredicate(ImmutableList.of(
      "blah", "my.package", "blah2"
    )).test("my/package/my.class"));
    Assert.assertTrue(DefaultArtifactInspector.getClassNameCheckPredicate(ImmutableList.of(
      "my.package", "my.package.subpackage"
    )).test("my/package/subpackage/my.class"));
    Assert.assertFalse(DefaultArtifactInspector.getClassNameCheckPredicate(ImmutableList.of(
      "my.package"
    )).test("my/package/subpackage/my.class"));
    Assert.assertFalse(DefaultArtifactInspector.getClassNameCheckPredicate(ImmutableList.of(
      "my.package"
    )).test("prefix/my/package/my.class"));
    Assert.assertFalse(DefaultArtifactInspector.getClassNameCheckPredicate(ImmutableList.of(
      "my.package"
    )).test("prefix/my/package/my.notclass"));
    Assert.assertFalse(DefaultArtifactInspector.getClassNameCheckPredicate(ImmutableList.of(
      "my.package"
    )).test("prefix/my/package/my.class/some.class"));
  }

  @Test
  public void testInspectPluginWithMissingSuperclassPropagatesNoClassDefFoundError()
      throws Exception {
    File incompleteJar = createClassOnlyJar(
        new File(TMP_FOLDER.newFolder(), "BrokenPlugin-1.0.0.jar"),
        BrokenPluginSubclass.class.getPackage().getName(),
        BrokenPluginSubclass.class);

    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "BrokenPlugin", "1.0.0");
    InvalidArtifactException thrown = Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            artifactId, incompleteJar, Collections.emptyList(), Collections.emptySet()));
    Assert.assertTrue(
        "Expected NoClassDefFoundError cause, but got: " + thrown.getCause(),
        thrown.getCause() instanceof NoClassDefFoundError);
  }

  @Test
  public void testInspectPluginFiltersNonExportedParentClassesAcrossParents() throws Exception {
    File incompleteJar = createClassOnlyJar(
        new File(TMP_FOLDER.newFolder(), "BrokenChildPlugin-1.0.0.jar"),
        BrokenPluginSubclass.class.getPackage().getName(),
        BrokenPluginSubclass.class);
    File parentJar = createClassOnlyJar(
        new File(TMP_FOLDER.newFolder(), "ParentWithPrivateHelper-1.0.0.jar"),
        InspectionApp.class.getPackage().getName(),
        InspectionApp.class, OmittedPluginSuperclass.class);

    Id.Artifact childId = Id.Artifact.from(Id.Namespace.DEFAULT, "BrokenChildPlugin", "1.0.0");
    Id.Artifact parentId = Id.Artifact.from(Id.Namespace.DEFAULT, "ParentWithPrivateHelper", "1.0.0");
    List<ArtifactDescriptor> parentDescriptor = Collections.singletonList(
        new ArtifactDescriptor(parentId.getNamespace().getId(), parentId.toArtifactId(),
            Locations.toLocation(parentJar)));

    InvalidArtifactException thrown = Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            childId, incompleteJar, parentDescriptor, Collections.emptySet()));
    Assert.assertTrue(
        "Expected NoClassDefFoundError cause, but got: " + thrown.getCause(),
        thrown.getCause() instanceof NoClassDefFoundError);

    // Multi-parent inspection must still expose Export-Package classes from intermediate parent plugins
    File childUsingMidExportJar = createClassOnlyJar(
        new File(TMP_FOLDER.newFolder(), "ChildUsingMidExport-1.0.0.jar"),
        ChildUsingMidExportPlugin.class.getPackage().getName(),
        ChildUsingMidExportPlugin.class);
    File nestedExportParentJar = createClassOnlyJar(
        new File(TMP_FOLDER.newFolder(), "MidPlugin-1.0.0.jar"),
        NestedConfigPlugin.class.getPackage().getName(),
        NestedConfigPlugin.class, NestedConfigPlugin.NestedConfig.class);
    Id.Artifact midId = Id.Artifact.from(Id.Namespace.DEFAULT, "MidPlugin", "1.0.0");
    List<ArtifactDescriptor> multiParents = ImmutableList.of(
        new ArtifactDescriptor(midId.getNamespace().getId(), midId.toArtifactId(),
            Locations.toLocation(nestedExportParentJar)),
        new ArtifactDescriptor(parentId.getNamespace().getId(), parentId.toArtifactId(),
            Locations.toLocation(parentJar)));
    ArtifactClasses inspected = artifactInspector.inspectArtifact(
        Id.Artifact.from(Id.Namespace.DEFAULT, "ChildUsingMidExport", "1.0.0"),
        childUsingMidExportJar, multiParents, Collections.emptySet()).getArtifactClasses();
    Assert.assertTrue(
        inspected.getPlugins().stream().anyMatch(p -> "childMidExport".equals(p.getName())));
  }

  @Test
  public void testTwoHopPluginHierarchyIsolatesIntermediatePluginFromRootLibs() throws Exception {
    // 1. Transitive non-exported class in root artifact must not leak into intermediate parent plugin
    File rootJar = createClassOnlyJar(
        new File(TMP_FOLDER.newFolder(), "RootWithPrivateHelper-1.0.0.jar"),
        InspectionApp.class.getPackage().getName(),
        InspectionApp.class, OmittedPluginSuperclass.class);
    Id.Artifact rootId = Id.Artifact.from(Id.Namespace.DEFAULT, "RootWithPrivateHelper", "1.0.0");
    ArtifactDescriptor rootDesc = new ArtifactDescriptor(
        rootId.getNamespace().getId(), rootId.toArtifactId(), Locations.toLocation(rootJar));

    String midBrokenConfigInternal = "com/example/midbroken/MidBrokenConfig";
    byte[] midBrokenConfigBytes = generateEmptyClassBytes(
        Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
        midBrokenConfigInternal,
        OmittedPluginSuperclass.class.getName().replace('.', '/'),
        null, null);
    File midBrokenJar = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "MidBroken-1.0.0.jar"),
        "com.example.midbroken",
        ImmutableMap.of(midBrokenConfigInternal + ".class", midBrokenConfigBytes),
        Collections.emptyMap());
    Id.Artifact midBrokenId = Id.Artifact.from(Id.Namespace.DEFAULT, "MidBroken", "1.0.0");
    ArtifactDescriptor midBrokenDesc = new ArtifactDescriptor(
        midBrokenId.getNamespace().getId(), midBrokenId.toArtifactId(),
        Locations.toLocation(midBrokenJar));

    String brokenGrandchildInternal = "com/example/grandchildbroken/BrokenGrandchildPlugin";
    byte[] brokenGrandchildBytes = generatePluginClassBytes(
        brokenGrandchildInternal, "brokenTwoHopChild", "L" + midBrokenConfigInternal + ";");
    File brokenGrandchildJar = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "BrokenGrandchild-1.0.0.jar"),
        "com.example.grandchildbroken",
        ImmutableMap.of(brokenGrandchildInternal + ".class", brokenGrandchildBytes),
        Collections.emptyMap());
    Id.Artifact brokenGrandchildId =
        Id.Artifact.from(Id.Namespace.DEFAULT, "BrokenGrandchild", "1.0.0");

    InvalidArtifactException leakThrown = Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            brokenGrandchildId, brokenGrandchildJar,
            ImmutableList.of(midBrokenDesc, rootDesc), Collections.emptySet()));
    Assert.assertTrue(
        "Expected NoClassDefFoundError cause, but got: " + leakThrown.getCause(),
        leakThrown.getCause() instanceof NoClassDefFoundError);

    // 2. Bundled lib/*.jar in root artifact (e.g. Guava 32) must not leak parent-first into
    //    an intermediate parent plugin that bundles its own incompatible version in lib/*.jar.
    String conflictDepInternal = "com/example/shaded/ConflictDep";
    // Root's lib/root-dep.jar defines ConflictDep as final (incompatible if loaded by MidPlugin)
    byte[] rootConflictDepBytes = generateEmptyClassBytes(
        Opcodes.ACC_PUBLIC | Opcodes.ACC_FINAL | Opcodes.ACC_SUPER,
        conflictDepInternal, "java/lang/Object", null, null);
    File rootDepJar = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "root-dep.jar"), null,
        ImmutableMap.of(conflictDepInternal + ".class", rootConflictDepBytes),
        Collections.emptyMap());
    File rootWithLibJar = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "RootWithShadedLib-1.0.0.jar"),
        InspectionApp.class.getPackage().getName(),
        Collections.emptyMap(),
        ImmutableMap.of("lib/root-dep.jar", rootDepJar));
    Id.Artifact rootLibId = Id.Artifact.from(Id.Namespace.DEFAULT, "RootWithShadedLib", "1.0.0");
    ArtifactDescriptor rootLibDesc = new ArtifactDescriptor(
        rootLibId.getNamespace().getId(), rootLibId.toArtifactId(),
        Locations.toLocation(rootWithLibJar));

    // MidPlugin's lib/mid-dep.jar defines non-final ConflictDep extending PluginConfig
    byte[] midConflictDepBytes = generateEmptyClassBytes(
        Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
        conflictDepInternal, PluginConfig.class.getName().replace('.', '/'),
        "midShadedProp", "Ljava/lang/String;");
    File midDepJar = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "mid-dep.jar"), null,
        ImmutableMap.of(conflictDepInternal + ".class", midConflictDepBytes),
        Collections.emptyMap());
    String midConfigInternal = "com/example/mid/MidExportedConfig";
    byte[] midConfigBytes = generateEmptyClassBytes(
        Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
        midConfigInternal, conflictDepInternal,
        "midOwnProp", "Ljava/lang/String;");
    File midWithLibJar = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "MidWithOwnLib-1.0.0.jar"),
        "com.example.mid",
        ImmutableMap.of(midConfigInternal + ".class", midConfigBytes),
        ImmutableMap.of("lib/mid-dep.jar", midDepJar));
    Id.Artifact midLibId = Id.Artifact.from(Id.Namespace.DEFAULT, "MidWithOwnLib", "1.0.0");
    ArtifactDescriptor midLibDesc = new ArtifactDescriptor(
        midLibId.getNamespace().getId(), midLibId.toArtifactId(),
        Locations.toLocation(midWithLibJar));

    String grandchildInternal = "com/example/grandchild/TwoHopChildPlugin";
    byte[] grandchildBytes = generatePluginClassBytes(
        grandchildInternal, "twoHopChild", "L" + midConfigInternal + ";");
    File grandchildJar = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "TwoHopChild-1.0.0.jar"),
        "com.example.grandchild",
        ImmutableMap.of(grandchildInternal + ".class", grandchildBytes),
        Collections.emptyMap());
    Id.Artifact grandchildId = Id.Artifact.from(Id.Namespace.DEFAULT, "TwoHopChild", "1.0.0");

    ArtifactClasses twoHopClasses = artifactInspector.inspectArtifact(
        grandchildId, grandchildJar,
        ImmutableList.of(midLibDesc, rootLibDesc), Collections.emptySet()).getArtifactClasses();
    PluginClass childPlugin = twoHopClasses.getPlugins().stream()
        .filter(p -> "twoHopChild".equals(p.getName()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("Expected twoHopChild plugin to be inspected"));
    Assert.assertTrue(childPlugin.getProperties().containsKey("midShadedProp"));
    Assert.assertTrue(childPlugin.getProperties().containsKey("midOwnProp"));
  }

  @Test
  public void testInspectAppCompiledForNewerJava() throws Exception {
    String appInternalName = "com/example/newjava/NewerJavaApp";
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    manifest.getMainAttributes().put(ManifestFields.MAIN_CLASS,
        "com.example.newjava.NewerJavaApp");
    File artifactFile = createJarWithManifest(
        new File(TMP_FOLDER.newFolder(), "NewerJavaApp-1.0.0.jar"), manifest,
        ImmutableMap.of(appInternalName + ".class", generateNewerJavaClassBytes(appInternalName)),
        Collections.emptyMap());
    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "NewerJavaApp", "1.0.0");

    InvalidArtifactException thrown = Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            artifactId, artifactFile, Collections.emptyList(), Collections.emptySet()));
    assertUnsupportedClassVersion(thrown, "com.example.newjava.NewerJavaApp");
  }

  @Test
  public void testInspectAdditionalPluginCompiledForNewerJava() throws Exception {
    String pluginInternalName = "com/example/newjava/NewerJavaPlugin";
    File artifactFile = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "NewerJavaPlugin-1.0.0.jar"), null,
        ImmutableMap.of(pluginInternalName + ".class",
            generateNewerJavaClassBytes(pluginInternalName)),
        Collections.emptyMap());
    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "NewerJavaPlugin", "1.0.0");
    PluginClass pluginClass = PluginClass.builder().setName("newer_java").setType("dummy")
        .setDescription("").setClassName("com.example.newjava.NewerJavaPlugin")
        .setProperties(ImmutableMap.of()).build();

    InvalidArtifactException thrown = Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            artifactId, artifactFile, Collections.emptyList(), ImmutableSet.of(pluginClass)));
    assertUnsupportedClassVersion(thrown, "com.example.newjava.NewerJavaPlugin");
  }

  @Test
  public void testInspectExportedPluginCompiledForNewerJava() throws Exception {
    String pluginInternalName = "com/example/newjava/NewerJavaPlugin";
    File artifactFile = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "NewerJavaExported-1.0.0.jar"), "com.example.newjava",
        ImmutableMap.of(pluginInternalName + ".class",
            generateNewerJavaClassBytes(pluginInternalName)),
        Collections.emptyMap());
    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "NewerJavaExported", "1.0.0");

    Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            artifactId, artifactFile, Collections.emptyList(), Collections.emptySet()));
  }

  @Test
  public void testInspectPluginWithCanaryEnumAnnotationDoesNotExecuteClinit() throws Exception {
    String canaryProp = "cdap.test.canary.plugin.enum." + System.nanoTime();
    System.clearProperty(canaryProp);
    try {
      String enumInternal = "com/example/canary/CanaryEnum";
      String annInternal = "com/example/canary/CanaryAnnotation";
      String configInternal = "com/example/canary/CanaryPluginConfig";
      final String pluginInternal = "com/example/canary/CanaryPlugin";

      final byte[] enumBytes = generateCanaryEnumBytes(enumInternal, canaryProp, "TRIGGER");
      final byte[] annBytes = generateCanaryAnnotationBytes(annInternal, enumInternal);

      // PluginConfig with its own <clinit> and a field carrying @CanaryAnnotation(TRIGGER)
      ClassWriter configCw = new ClassWriter(ClassWriter.COMPUTE_MAXS);
      configCw.visit(Opcodes.V11, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
          configInternal, null, PluginConfig.class.getName().replace('.', '/'), null);
      addCanaryClinit(configCw, canaryProp, "CONFIG_CLINIT");
      FieldVisitor fv = configCw.visitField(Opcodes.ACC_PRIVATE, "rawField",
          "Ljava/lang/String;", null, null);
      AnnotationVisitor fieldNameAv = fv.visitAnnotation(Type.getDescriptor(Name.class), true);
      fieldNameAv.visit("value", "secretProp");
      fieldNameAv.visitEnd();
      AnnotationVisitor fieldDescAv = fv.visitAnnotation(
          Type.getDescriptor(Description.class), true);
      fieldDescAv.visit("value", "canary field desc");
      fieldDescAv.visitEnd();
      fv.visitAnnotation(Type.getDescriptor(Macro.class), true).visitEnd();
      fv.visitAnnotation(Type.getDescriptor(Nullable.class), true).visitEnd();
      AnnotationVisitor fieldCanaryAv = fv.visitAnnotation("L" + annInternal + ";", true);
      fieldCanaryAv.visitEnum("value", "L" + enumInternal + ";", "TRIGGER");
      fieldCanaryAv.visitEnd();
      fv.visitEnd();
      addDefaultConstructor(configCw, PluginConfig.class.getName().replace('.', '/'));
      configCw.visitEnd();

      // @Plugin class carrying @CanaryAnnotation(TRIGGER) + its own <clinit>
      ClassWriter pluginCw = new ClassWriter(ClassWriter.COMPUTE_MAXS);
      pluginCw.visit(Opcodes.V11, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
          pluginInternal, null, "java/lang/Object", null);
      addCanaryClinit(pluginCw, canaryProp, "PLUGIN_CLINIT");
      AnnotationVisitor pluginAv = pluginCw.visitAnnotation(Type.getDescriptor(Plugin.class), true);
      pluginAv.visit("type", "dummy");
      pluginAv.visitEnd();
      AnnotationVisitor nameAv = pluginCw.visitAnnotation(Type.getDescriptor(Name.class), true);
      nameAv.visit("value", "canaryPlugin");
      nameAv.visitEnd();
      AnnotationVisitor canaryAv = pluginCw.visitAnnotation("L" + annInternal + ";", true);
      canaryAv.visitEnum("value", "L" + enumInternal + ";", "TRIGGER");
      canaryAv.visitEnd();
      pluginCw.visitField(Opcodes.ACC_PRIVATE, "config", "L" + configInternal + ";", null, null)
          .visitEnd();
      addDefaultConstructor(pluginCw, "java/lang/Object");
      pluginCw.visitEnd();

      File jarFile = createCustomBundleJar(
          new File(TMP_FOLDER.newFolder(), "CanaryPlugin-1.0.0.jar"), "com.example.canary",
          ImmutableMap.of(
              enumInternal + ".class", enumBytes,
              annInternal + ".class", annBytes,
              configInternal + ".class", configCw.toByteArray(),
              pluginInternal + ".class", pluginCw.toByteArray()),
          Collections.emptyMap());

      Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "CanaryPlugin", "1.0.0");
      ArtifactClasses classes = artifactInspector.inspectArtifact(
          artifactId, jarFile, Collections.emptyList(), Collections.emptySet())
          .getArtifactClasses();

      Assert.assertNull("Static initializer must never execute during plugin inspection",
          System.getProperty(canaryProp));
      PluginClass expected = PluginClass.builder()
          .setName("canaryPlugin")
          .setType("dummy")
          .setDescription("")
          .setClassName("com.example.canary.CanaryPlugin")
          .setConfigFieldName("config")
          .setProperties(ImmutableMap.of(
              "secretProp",
              new PluginPropertyField("secretProp", "canary field desc", "string", false, true)))
          .build();
      Assert.assertEquals(Collections.singleton(expected), classes.getPlugins());
    } finally {
      System.clearProperty(canaryProp);
    }
  }

  @Test
  public void testInspectApplicationAndConfigWithCanaryEnumDoesNotExecuteClinit() throws Exception {
    String canaryProp = "cdap.test.canary.app.enum." + System.nanoTime();
    System.clearProperty(canaryProp);
    try {
      String annEnumInternal = "com/example/canaryapp/AnnCanaryEnum";
      String fieldEnumInternal = "com/example/canaryapp/FieldCanaryEnum";
      String annInternal = "com/example/canaryapp/CanaryAnnotation";
      String configInternal = "com/example/canaryapp/CanaryAppConfig";
      final String appInternal = "com/example/canaryapp/CanaryApp";

      final byte[] annEnumBytes = generateCanaryEnumBytes(annEnumInternal, canaryProp, "TRIGGER");
      final byte[] fieldEnumBytes = generateCanaryEnumBytes(
          fieldEnumInternal, canaryProp, "ALPHA", "BETA");
      final byte[] annBytes = generateCanaryAnnotationBytes(annInternal, annEnumInternal);

      // Config class with @CanaryAnnotation, <clinit>, String field, and FieldCanaryEnum field
      ClassWriter configCw = new ClassWriter(ClassWriter.COMPUTE_MAXS);
      configCw.visit(Opcodes.V11, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
          configInternal, null, Config.class.getName().replace('.', '/'), null);
      addCanaryClinit(configCw, canaryProp, "APP_CONFIG_CLINIT");
      AnnotationVisitor cfgCanaryAv = configCw.visitAnnotation("L" + annInternal + ";", true);
      cfgCanaryAv.visitEnum("value", "L" + annEnumInternal + ";", "TRIGGER");
      cfgCanaryAv.visitEnd();
      configCw.visitField(Opcodes.ACC_PRIVATE, "host", "Ljava/lang/String;", null, null).visitEnd();
      configCw.visitField(Opcodes.ACC_PRIVATE, "mode", "L" + fieldEnumInternal + ";", null, null)
          .visitEnd();
      addDefaultConstructor(configCw, Config.class.getName().replace('.', '/'));
      configCw.visitEnd();

      // Application class with @Requirements, @CanaryAnnotation, and <clinit>
      String abstractAppInternal = AbstractApplication.class.getName().replace('.', '/');
      ClassWriter appCw = new ClassWriter(ClassWriter.COMPUTE_MAXS);
      appCw.visit(Opcodes.V11, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
          appInternal, "L" + abstractAppInternal + "<L" + configInternal + ";>;",
          abstractAppInternal, null);
      addCanaryClinit(appCw, canaryProp, "APP_CLINIT");
      AnnotationVisitor reqAv = appCw.visitAnnotation(
          Type.getDescriptor(io.cdap.cdap.api.annotation.Requirements.class), true);
      AnnotationVisitor capsAv = reqAv.visitArray("capabilities");
      capsAv.visit(null, "cdc");
      capsAv.visitEnd();
      reqAv.visitEnd();
      AnnotationVisitor appCanaryAv = appCw.visitAnnotation("L" + annInternal + ";", true);
      appCanaryAv.visitEnum("value", "L" + annEnumInternal + ";", "TRIGGER");
      appCanaryAv.visitEnd();
      addDefaultConstructor(appCw, abstractAppInternal);
      MethodVisitor configureMv = appCw.visitMethod(
          Opcodes.ACC_PUBLIC, "configure", "()V", null, null);
      configureMv.visitCode();
      configureMv.visitInsn(Opcodes.RETURN);
      configureMv.visitMaxs(0, 1);
      configureMv.visitEnd();
      appCw.visitEnd();

      Manifest manifest = new Manifest();
      manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
      manifest.getMainAttributes().put(ManifestFields.MAIN_CLASS, "com.example.canaryapp.CanaryApp");
      File jarFile = createJarWithManifest(
          new File(TMP_FOLDER.newFolder(), "CanaryApp-1.0.0.jar"), manifest,
          ImmutableMap.of(
              annEnumInternal + ".class", annEnumBytes,
              fieldEnumInternal + ".class", fieldEnumBytes,
              annInternal + ".class", annBytes,
              configInternal + ".class", configCw.toByteArray(),
              appInternal + ".class", appCw.toByteArray()),
          Collections.emptyMap());

      Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "CanaryApp", "1.0.0");
      ArtifactClasses classes = artifactInspector.inspectArtifact(
          artifactId, jarFile, Collections.emptyList(), Collections.emptySet())
          .getArtifactClasses();

      Assert.assertNull("Static initializer must never execute during application inspection",
          System.getProperty(canaryProp));
      Schema expectedSchema = Schema.recordOf(
          "com.example.canaryapp.CanaryAppConfig",
          Schema.Field.of("host", Schema.of(Schema.Type.STRING)),
          Schema.Field.of("mode", Schema.enumWith("ALPHA", "BETA")));
      ApplicationClass expectedApp = new ApplicationClass(
          "com.example.canaryapp.CanaryApp", "", expectedSchema,
          new Requirements(Collections.emptySet(), Collections.singleton("cdc")));
      Assert.assertEquals(Collections.singleton(expectedApp), classes.getApps());
    } finally {
      System.clearProperty(canaryProp);
    }
  }

  @Test
  public void testInspectAdditionalPluginWithCanaryClinitDoesNotExecuteClinit() throws Exception {
    String canaryProp = "cdap.test.canary.additional." + System.nanoTime();
    System.clearProperty(canaryProp);
    try {
      String pluginInternal = "com/example/canaryadd/AdditionalCanaryPlugin";
      ClassWriter cw = new ClassWriter(ClassWriter.COMPUTE_MAXS);
      cw.visit(Opcodes.V11, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
          pluginInternal, null, "java/lang/Object", null);
      addCanaryClinit(cw, canaryProp, "ADDITIONAL_CLINIT");
      addDefaultConstructor(cw, "java/lang/Object");
      cw.visitEnd();

      File jarFile = createCustomBundleJar(
          new File(TMP_FOLDER.newFolder(), "AdditionalCanary-1.0.0.jar"), null,
          ImmutableMap.of(pluginInternal + ".class", cw.toByteArray()),
          Collections.emptyMap());
      Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "AdditionalCanary", "1.0.0");
      PluginClass pluginClass = PluginClass.builder()
          .setName("additionalCanary").setType("dummy").setDescription("")
          .setClassName("com.example.canaryadd.AdditionalCanaryPlugin")
          .setProperties(Collections.emptyMap()).build();

      artifactInspector.inspectArtifact(
          artifactId, jarFile, Collections.emptyList(), ImmutableSet.of(pluginClass));
      Assert.assertNull("Static initializer must never execute for additionalPlugins",
          System.getProperty(canaryProp));
    } finally {
      System.clearProperty(canaryProp);
    }
  }

  @Test
  public void testGetArtifactRequirementsDoesNotExecuteCanaryEnumClinit() {
    Requirements reqs = artifactInspector.getArtifactRequirements(
        CanaryRequirementsClass.class);
    Assert.assertEquals(new Requirements(Collections.emptySet(), Collections.singleton("cdc")),
        reqs);
    Assert.assertFalse("Enum referenced by unrelated annotation must not be initialized",
        REQUIREMENTS_CANARY_EXECUTED.get());
  }

  @Test
  public void testInspectCircularHierarchyRejectedCleanly() throws Exception {
    String cycleA = "com/example/cycle/CycleA";
    String cycleB = "com/example/cycle/CycleB";
    byte[] cycleFirstBytes = generateEmptyClassBytes(
        Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER, cycleA, cycleB, null, null);
    byte[] cycleSecondBytes = generateEmptyClassBytes(
        Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER, cycleB, cycleA, null, null);

    // 1. Circular Application main class
    Manifest appManifest = new Manifest();
    appManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    appManifest.getMainAttributes().put(ManifestFields.MAIN_CLASS, "com.example.cycle.CycleA");
    File appJar = createJarWithManifest(
        new File(TMP_FOLDER.newFolder(), "CycleApp-1.0.0.jar"), appManifest,
        ImmutableMap.of(cycleA + ".class", cycleFirstBytes, cycleB + ".class", cycleSecondBytes),
        Collections.emptyMap());
    InvalidArtifactException appThrown = Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            Id.Artifact.from(Id.Namespace.DEFAULT, "CycleApp", "1.0.0"),
            appJar, Collections.emptyList(), Collections.emptySet()));
    Assert.assertTrue("Expected ClassCircularityError cause, got: " + appThrown.getCause(),
        appThrown.getCause() instanceof ClassCircularityError);

    // 2. Circular @Plugin class
    ClassWriter pluginCw = new ClassWriter(0);
    pluginCw.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
        cycleA, null, cycleB, null);
    AnnotationVisitor pluginAv = pluginCw.visitAnnotation(Type.getDescriptor(Plugin.class), true);
    pluginAv.visit("type", "dummy");
    pluginAv.visitEnd();
    pluginCw.visitEnd();
    File pluginJar = createCustomBundleJar(
        new File(TMP_FOLDER.newFolder(), "CyclePlugin-1.0.0.jar"), "com.example.cycle",
        ImmutableMap.of(cycleA + ".class", pluginCw.toByteArray(),
            cycleB + ".class", cycleSecondBytes),
        Collections.emptyMap());
    InvalidArtifactException pluginThrown = Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            Id.Artifact.from(Id.Namespace.DEFAULT, "CyclePlugin", "1.0.0"),
            pluginJar, Collections.emptyList(), Collections.emptySet()));
    Assert.assertTrue("Expected ClassCircularityError cause, got: " + pluginThrown.getCause(),
        pluginThrown.getCause() instanceof ClassCircularityError);
  }

  @Test
  public void testInspectCorruptedAndProhibitedClassesRejectedCleanly() throws Exception {
    byte[] garbageBytes = new byte[]{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07};
    Manifest badMagicManifest = new Manifest();
    badMagicManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    badMagicManifest.getMainAttributes().put(ManifestFields.MAIN_CLASS,
        "com.example.corrupt.CorruptApp");
    File badMagicJar = createJarWithManifest(
        new File(TMP_FOLDER.newFolder(), "CorruptApp-1.0.0.jar"), badMagicManifest,
        ImmutableMap.of("com/example/corrupt/CorruptApp.class", garbageBytes),
        Collections.emptyMap());
    InvalidArtifactException corruptThrown = Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            Id.Artifact.from(Id.Namespace.DEFAULT, "CorruptApp", "1.0.0"),
            badMagicJar, Collections.emptyList(), Collections.emptySet()));
    Assert.assertTrue("Expected ClassFormatError cause, got: " + corruptThrown.getCause(),
        corruptThrown.getCause() instanceof ClassFormatError);

    // Prohibited java.* class in user jar
    String fakeJavaInternal = "java/lang/FakeProhibitedApp";
    byte[] fakeJavaBytes = generateEmptyClassBytes(
        Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER, fakeJavaInternal,
        AbstractApplication.class.getName().replace('.', '/'), null, null);
    Manifest prohibitedManifest = new Manifest();
    prohibitedManifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    prohibitedManifest.getMainAttributes().put(ManifestFields.MAIN_CLASS,
        "java.lang.FakeProhibitedApp");
    File prohibitedJar = createJarWithManifest(
        new File(TMP_FOLDER.newFolder(), "ProhibitedApp-1.0.0.jar"), prohibitedManifest,
        ImmutableMap.of(fakeJavaInternal + ".class", fakeJavaBytes),
        Collections.emptyMap());
    Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            Id.Artifact.from(Id.Namespace.DEFAULT, "ProhibitedApp", "1.0.0"),
            prohibitedJar, Collections.emptyList(), Collections.emptySet()));
  }

  @Test
  public void testInspectGenericApplicationAndPluginConfig() throws Exception {
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(ManifestFields.EXPORT_PACKAGE,
        GenericTestPlugin.class.getPackage().getName());
    File jarFile = createJar(SubGenericApp.class,
        new File(TMP_FOLDER.newFolder(), "GenericApp-1.0.0.jar"), manifest);
    Id.Artifact artifactId = Id.Artifact.from(Id.Namespace.DEFAULT, "GenericApp", "1.0.0");

    ArtifactClasses classes = artifactInspector.inspectArtifact(
        artifactId, jarFile, Collections.emptyList(), Collections.emptySet())
        .getArtifactClasses();

    Schema expectedAppSchema = new ReflectionSchemaGenerator(false)
        .generate(GenericAppConfig.class);
    ApplicationClass expectedApp = new ApplicationClass(
        SubGenericApp.class.getName(), "", expectedAppSchema, Requirements.EMPTY);
    Assert.assertEquals(Collections.singleton(expectedApp), classes.getApps());

    PluginClass genericPlugin = classes.getPlugins().stream()
        .filter(p -> "genericPlugin".equals(p.getName()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("Expected genericPlugin to be inspected"));
    Assert.assertEquals(
        new PluginPropertyField("typedValue", "", "int", false, false),
        genericPlugin.getProperties().get("typedValue"));
    Assert.assertEquals(
        new PluginPropertyField("items", "", "string[]", true, false),
        genericPlugin.getProperties().get("items"));

    // Unresolved parameterized Application config must be rejected
    File unresolvedJar = createJar(UnresolvedParamApp.class,
        new File(TMP_FOLDER.newFolder(), "UnresolvedApp-1.0.0.jar"), new Manifest());
    Assert.assertThrows(
        InvalidArtifactException.class,
        () -> artifactInspector.inspectArtifact(
            Id.Artifact.from(Id.Namespace.DEFAULT, "UnresolvedApp", "1.0.0"),
            unresolvedJar, Collections.emptyList(), Collections.emptySet()));
  }

  private static void addDefaultConstructor(ClassWriter cw, String superInternalName) {
    MethodVisitor mv = cw.visitMethod(Opcodes.ACC_PUBLIC, "<init>", "()V", null, null);
    mv.visitCode();
    mv.visitVarInsn(Opcodes.ALOAD, 0);
    mv.visitMethodInsn(Opcodes.INVOKESPECIAL, superInternalName, "<init>", "()V", false);
    mv.visitInsn(Opcodes.RETURN);
    mv.visitMaxs(1, 1);
    mv.visitEnd();
  }

  private static void addCanaryClinit(ClassWriter cw, String propKey, String propValue) {
    MethodVisitor clinit = cw.visitMethod(Opcodes.ACC_STATIC, "<clinit>", "()V", null, null);
    clinit.visitCode();
    clinit.visitLdcInsn(propKey);
    clinit.visitLdcInsn(propValue);
    clinit.visitMethodInsn(Opcodes.INVOKESTATIC, "java/lang/System", "setProperty",
        "(Ljava/lang/String;Ljava/lang/String;)Ljava/lang/String;", false);
    clinit.visitInsn(Opcodes.POP);
    clinit.visitTypeInsn(Opcodes.NEW, "java/lang/RuntimeException");
    clinit.visitInsn(Opcodes.DUP);
    clinit.visitLdcInsn("CANARY_CLINIT_EXECUTED:" + propValue);
    clinit.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/lang/RuntimeException", "<init>",
        "(Ljava/lang/String;)V", false);
    clinit.visitInsn(Opcodes.ATHROW);
    clinit.visitMaxs(3, 0);
    clinit.visitEnd();
  }

  private static byte[] generateCanaryEnumBytes(String enumInternal, String canaryProp,
      String... constantNames) {
    ClassWriter cw = new ClassWriter(ClassWriter.COMPUTE_MAXS);
    cw.visit(Opcodes.V11, Opcodes.ACC_PUBLIC | Opcodes.ACC_FINAL | Opcodes.ACC_SUPER
            | Opcodes.ACC_ENUM,
        enumInternal, "Ljava/lang/Enum<L" + enumInternal + ";>;", "java/lang/Enum", null);
    for (String constant : constantNames) {
      cw.visitField(Opcodes.ACC_PUBLIC | Opcodes.ACC_STATIC | Opcodes.ACC_FINAL | Opcodes.ACC_ENUM,
          constant, "L" + enumInternal + ";", null, null).visitEnd();
    }
    addCanaryClinit(cw, canaryProp, "ENUM_CLINIT:" + enumInternal);
    cw.visitEnd();
    return cw.toByteArray();
  }

  private static byte[] generateCanaryAnnotationBytes(String annInternal, String enumInternal) {
    ClassWriter cw = new ClassWriter(0);
    cw.visit(Opcodes.V11,
        Opcodes.ACC_PUBLIC | Opcodes.ACC_ABSTRACT | Opcodes.ACC_INTERFACE | Opcodes.ACC_ANNOTATION,
        annInternal, null, "java/lang/Object", new String[]{"java/lang/annotation/Annotation"});
    AnnotationVisitor retAv = cw.visitAnnotation(Type.getDescriptor(Retention.class), true);
    retAv.visitEnum("value", Type.getDescriptor(RetentionPolicy.class), "RUNTIME");
    retAv.visitEnd();
    cw.visitMethod(Opcodes.ACC_PUBLIC | Opcodes.ACC_ABSTRACT, "value",
        "()L" + enumInternal + ";", null, null).visitEnd();
    cw.visitEnd();
    return cw.toByteArray();
  }

  private static void assertUnsupportedClassVersion(InvalidArtifactException thrown,
      String className) {
    Assert.assertTrue(
        "Expected UnsupportedClassVersionError cause, but got: " + thrown.getCause(),
        thrown.getCause() instanceof UnsupportedClassVersionError);
    Assert.assertTrue(thrown.getMessage(), thrown.getMessage().contains(className));
    Assert.assertTrue(thrown.getMessage(), thrown.getMessage().contains(
        "compiled for Java " + System.getProperty("java.specification.version")));
  }

  /**
   * Generates an empty class whose class file major version is newer than the running JVM
   * supports, which is what a class compiled for Java 17 (major version 61) looks like on Java 11.
   */
  private static byte[] generateNewerJavaClassBytes(String internalName) {
    byte[] bytes = generateEmptyClassBytes(Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER, internalName,
        "java/lang/Object", null, null);
    int runtimeMajorVersion = (int) Double.parseDouble(System.getProperty("java.class.version"));
    int majorVersion = Math.max(61, runtimeMajorVersion + 1);
    // Bytes 6 and 7 of a class file hold the major version, big-endian.
    bytes[6] = (byte) (majorVersion >> 8);
    bytes[7] = (byte) majorVersion;
    return bytes;
  }

  private static byte[] generateEmptyClassBytes(int access, String internalName,
      String superInternalName, String optionalFieldName, String optionalFieldDesc) {
    ClassWriter cw = new ClassWriter(0);
    cw.visit(Opcodes.V1_8, access, internalName, null, superInternalName, null);
    if (optionalFieldName != null) {
      cw.visitField(Opcodes.ACC_PRIVATE, optionalFieldName, optionalFieldDesc, null, null)
          .visitEnd();
    }
    MethodVisitor mv = cw.visitMethod(Opcodes.ACC_PUBLIC, "<init>", "()V", null, null);
    mv.visitCode();
    mv.visitVarInsn(Opcodes.ALOAD, 0);
    mv.visitMethodInsn(Opcodes.INVOKESPECIAL, superInternalName, "<init>", "()V", false);
    mv.visitInsn(Opcodes.RETURN);
    mv.visitMaxs(1, 1);
    mv.visitEnd();
    cw.visitEnd();
    return cw.toByteArray();
  }

  private static byte[] generatePluginClassBytes(String internalName, String pluginName,
      String configFieldDesc) {
    ClassWriter cw = new ClassWriter(0);
    cw.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC | Opcodes.ACC_SUPER,
        internalName, null, "java/lang/Object", null);
    AnnotationVisitor pluginAv = cw.visitAnnotation(
        "L" + Plugin.class.getName().replace('.', '/') + ";", true);
    pluginAv.visit("type", "dummy");
    pluginAv.visitEnd();
    AnnotationVisitor nameAv = cw.visitAnnotation(
        "L" + Name.class.getName().replace('.', '/') + ";", true);
    nameAv.visit("value", pluginName);
    nameAv.visitEnd();
    cw.visitField(Opcodes.ACC_PRIVATE, "config", configFieldDesc, null, null).visitEnd();
    MethodVisitor mv = cw.visitMethod(Opcodes.ACC_PUBLIC, "<init>", "()V", null, null);
    mv.visitCode();
    mv.visitVarInsn(Opcodes.ALOAD, 0);
    mv.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/lang/Object", "<init>", "()V", false);
    mv.visitInsn(Opcodes.RETURN);
    mv.visitMaxs(1, 1);
    mv.visitEnd();
    cw.visitEnd();
    return cw.toByteArray();
  }

  private static File createCustomBundleJar(File destFile, String exportPackage,
      Map<String, byte[]> classEntries, Map<String, File> embeddedJars) throws IOException {
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    if (exportPackage != null) {
      manifest.getMainAttributes().put(ManifestFields.EXPORT_PACKAGE, exportPackage);
    }
    return createJarWithManifest(destFile, manifest, classEntries, embeddedJars);
  }

  private static File createJarWithManifest(File destFile, Manifest manifest,
      Map<String, byte[]> classEntries, Map<String, File> embeddedJars) throws IOException {
    try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(destFile), manifest)) {
      for (Map.Entry<String, byte[]> entry : classEntries.entrySet()) {
        jos.putNextEntry(new JarEntry(entry.getKey()));
        jos.write(entry.getValue());
        jos.closeEntry();
      }
      for (Map.Entry<String, File> embedded : embeddedJars.entrySet()) {
        jos.putNextEntry(new JarEntry(embedded.getKey()));
        com.google.common.io.Files.asByteSource(embedded.getValue()).copyTo(jos);
        jos.closeEntry();
      }
    }
    return destFile;
  }

  private File createClassOnlyJar(File destFile, String exportPackage, Class<?>... classes)
      throws IOException {
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    manifest.getMainAttributes().put(ManifestFields.EXPORT_PACKAGE, exportPackage);
    try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(destFile), manifest)) {
      for (Class<?> cls : classes) {
        String classResource = cls.getName().replace('.', '/') + ".class";
        try (InputStream classBytes = getClass().getClassLoader().getResourceAsStream(classResource)) {
          Assert.assertNotNull(classBytes);
          jos.putNextEntry(new JarEntry(classResource));
          ByteStreams.copy(classBytes, jos);
          jos.closeEntry();
        }
      }
    }
    return destFile;
  }

  /**
   * Unpackaged base class omitted from the incomplete plugin test jar.
   */
  public static class OmittedPluginSuperclass {
  }

  /**
   * Plugin whose config references an intermediate parent plugin's exported class.
   */
  @Plugin(type = "dummy")
  @Name("childMidExport")
  public static class ChildUsingMidExportPlugin {
    @SuppressWarnings({"unused", "java:S1068"})
    private NestedConfigPlugin.NestedConfig config;
  }

  /**
   * Annotated plugin class whose superclass is omitted from the test jar to trigger NoClassDefFoundError.
   */
  @Plugin(type = "dummy")
  @Name("brokenSubclass")
  public static class BrokenPluginSubclass extends OmittedPluginSuperclass {
  }

  private static final AtomicBoolean REQUIREMENTS_CANARY_EXECUTED = new AtomicBoolean(false);

  /**
   * Enum whose static initializer records execution in {@link #REQUIREMENTS_CANARY_EXECUTED}.
   */
  public enum RequirementsCanaryEnum {
    TRIGGER;

    static {
      REQUIREMENTS_CANARY_EXECUTED.set(true);
    }
  }

  /**
   * Runtime annotation referencing {@link RequirementsCanaryEnum}.
   */
  @Retention(RetentionPolicy.RUNTIME)
  public @interface RequirementsCanaryAnnotation {
    RequirementsCanaryEnum value();
  }

  /**
   * Class annotated with both {@link io.cdap.cdap.api.annotation.Requirements} and a custom
   * annotation referencing {@link RequirementsCanaryEnum}.
   */
  @io.cdap.cdap.api.annotation.Requirements(capabilities = "cdc")
  @RequirementsCanaryAnnotation(RequirementsCanaryEnum.TRIGGER)
  public static class CanaryRequirementsClass {
  }

  /**
   * Config for testing multi-level generic Application inspection.
   */
  public static class GenericAppConfig extends Config {
    @SuppressWarnings("unused")
    private String name;
  }

  /**
   * Intermediate generic base application.
   */
  public abstract static class BaseGenericApp<X, C extends Config> extends AbstractApplication<C> {
    @Override
    public void configure() {
    }
  }

  /**
   * Concrete application resolving its Config type through multiple generic levels.
   */
  public static class SubGenericApp extends BaseGenericApp<String, GenericAppConfig> {
  }

  /**
   * Application whose Config type parameter remains unresolved.
   */
  public static class UnresolvedParamApp<C extends GenericAppConfig>
      extends AbstractApplication<C> {
    @Override
    public void configure() {
    }
  }

  /**
   * Generic base plugin config.
   */
  public abstract static class BaseGenericPluginConfig<T> extends PluginConfig {
    @Nullable
    @SuppressWarnings("unused")
    private T typedValue;
  }

  /**
   * Concrete plugin config binding {@code T} to {@link Integer} and declaring an array field.
   */
  public static class ConcreteGenericPluginConfig extends BaseGenericPluginConfig<Integer> {
    @SuppressWarnings("unused")
    private String[] items;
  }

  /**
   * Plugin using a generic {@link PluginConfig} hierarchy.
   */
  @Plugin(type = "dummy")
  @Name("genericPlugin")
  public static class GenericTestPlugin {
    @SuppressWarnings("unused")
    private ConcreteGenericPluginConfig config;
  }

  private File getAppFile() throws IOException {
    Manifest manifest = new Manifest();
    manifest.getMainAttributes().put(ManifestFields.EXPORT_PACKAGE, InspectionApp.class.getPackage().getName());
    return createJar(InspectionApp.class, new File(TMP_FOLDER.newFolder(), "InspectionApp-1.0.0.jar"), manifest);
  }

  private static File createJar(Class<?> cls, File destFile, Manifest manifest) throws IOException {
    Location deploymentJar = AppJarHelper.createDeploymentJar(new LocalLocationFactory(TMP_FOLDER.newFolder()),
                                                              cls, manifest);
    DirUtils.mkdirs(destFile.getParentFile());
    Locations.linkOrCopyOverwrite(deploymentJar, destFile);
    return destFile;
  }
}
