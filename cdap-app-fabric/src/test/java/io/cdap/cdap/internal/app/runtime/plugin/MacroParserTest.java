/*
 * Copyright © 2016 Cask Data, Inc.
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

package io.cdap.cdap.internal.app.runtime.plugin;


import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import io.cdap.cdap.api.macro.InvalidMacroException;
import io.cdap.cdap.api.macro.MacroEvaluator;
import io.cdap.cdap.api.macro.MacroObjectType;
import io.cdap.cdap.api.macro.MacroParserOptions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.Assert;
import org.junit.Test;

public class MacroParserTest {

  // Test containsMacro Parsing

  @Test
  public void testContainsUndefinedMacro() throws InvalidMacroException {
    assertContainsMacroParsing("${undefined}", true);
  }

  @Test
  public void testContainsExcessivelyEscapedMacro() throws InvalidMacroException {
    assertContainsMacroParsing("\\${${macro}}\\${${{\\}}}\\escaped\\${one}${fun${\\${escapedMacroLiteral\\}}}\\no-op",
                               true);
  }

  @Test
  public void testContainsSimpleEscapedMacro() throws InvalidMacroException {
    assertContainsMacroParsing("$${{\\}}", true);
    assertSubstitution("\\${val}", "${val}", Collections.emptyMap(), Collections.emptyMap());
  }

  @Test
  public void testContainsDoublyEscapedMacro() throws InvalidMacroException {
    assertContainsMacroParsing("\\\\file\\\\path\\\\name\\\\${filePathMacro}", true);
  }

  @Test
  public void testContainsConsecutiveMacros() throws InvalidMacroException {
    assertContainsMacroParsing("${simpleHostname}/${simplePath}:${simplePort}", true);
  }

  @Test
  public void testContainsManyMacros() throws InvalidMacroException {
    assertContainsMacroParsing("${l}${o}${c}${a}${l}${hostSuffix}", true);
  }

  @Test
  public void testContainsNestedMacros() throws InvalidMacroException {
    assertContainsMacroParsing("${nested${macros${are${ok}}}}", true);
  }

  @Test(expected = InvalidMacroException.class)
  public void testContainsBadlyFormattedNestedMacros() {
    assertContainsMacroParsing("${nested${macros${are${ok}}}", true);
  }

  @Test(expected = InvalidMacroException.class)
  public void containsBadlyFormattedMacro() throws InvalidMacroException {
    assertContainsMacroParsing("${badFormatting", false);
  }

  @Test(expected = InvalidMacroException.class)
  public void containsEmptyMacro() throws InvalidMacroException {
    assertContainsMacroParsing("${}", true);
  }

  @Test(expected = InvalidMacroException.class)
  public void containsEmptyMacroInsideNestedMacro() throws InvalidMacroException {
    assertContainsMacroParsing("${abc${}}", true);
  }

  @Test
  public void containsNoMacro() throws InvalidMacroException {
    assertContainsMacroParsing("hostname/path:port", false);
  }

  @Test
  public void containsNoEscapedMacro() {
    assertContainsMacroParsing("\\{definitely\\{not\\{test(aMacro)}}}", false);
  }


  // Test Macro Substitution

  @Test(expected = InvalidMacroException.class)
  public void testUndefinedMacro() throws InvalidMacroException {
    assertSubstitution("${undefined}", "", Collections.emptyMap(), Collections.emptyMap());
  }

  /**
   * Tests if empty string can be passed as arguments to a macro function.
   * Expands the following macro tree of depth 1:
   *
   *          ${test()}
   *              |
   *          emptyMacro
   */
  @Test
  public void testEmptyArguments() throws InvalidMacroException {
    Map<String, String> macroFunctionSubstitutions = ImmutableMap.<String, String>builder()
      .put("", "emptyMacro")
      .build();
    assertSubstitution("${test()}", "emptyMacro", Collections.emptyMap(), macroFunctionSubstitutions);
  }

  /**
   * Tests if escape indicator '\' is not replaced when not followed by a macro syntax token.
   * Expands the following macro tree of depth 2:
   *
   *     ------ \test\${${macro}}\${${}}\escaped\${one}${fun${\${escapedMacroLiteral\}}}\no-op ------
   *     |                                        |                                                 |
   * \test${42}                       ${brackets}\escaped${one}                             ${funTimes}\no-op
   *                                                                                                |
   *                                                                                            ahead\no-op
   */
  @Test
  public void testNoUnnecessaryReplacement() {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      .put("{}", "brackets")
      .put("macro", "42")
      .put("${escapedMacroLiteral}", "Times")
      .put("escapedMacroLiteral", "SHOULD NOT EVALUATE")
      .put("funTimes", "ahead")
      .build();
    assertSubstitution("\\\\test\\${${macro}}\\${${{\\}}}-escaped\\${one}${fun${\\${escapedMacroLiteral\\}}}\\\\no-op",
                       "\\test${42}${brackets}-escaped${one}ahead\\no-op", properties,
                       Collections.emptyMap());
  }

  /**
   * Tests simple escaping of property macros.
   * Expands the following macro tree of depth 1:
   *
   *              $${{\}}
   *                 |
   *             $brackets
   */
  @Test
  public void propertyBracketEscapingTest() throws InvalidMacroException {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      .put("{}", "brackets")
      .build();
    assertSubstitution("$${{\\}}", "$brackets", properties, Collections.emptyMap());
  }

  @Test
  public void testRidiculousSyntaxEscaping() throws InvalidMacroException {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      .put("{}", "brackets")
      .put("macro", "42")
      .put("${escapedMacroLiteral}", "Times")
      .put("escapedMacroLiteral", "SHOULD NOT EVALUATE")
      .put("funTimes", "ahead")
      .build();
    assertSubstitution("\\${${macro}}\\${${{\\}}}\\${one}${fun${\\${escapedMacroLiteral\\}}}",
                       "${42}${brackets}${one}ahead", properties, Collections.emptyMap());
  }

  /**
   * Tests if an exception is thrown on a nonexistent/unspecified macro.
   */
  @Test(expected = InvalidMacroException.class)
  public void testNonexistentMacro() throws InvalidMacroException {
    assertSubstitution("${test(invalid)}", "", Collections.emptyMap(), Collections.emptyMap());
  }

  /**
   * Tests if an exception is thrown if substitution depth exceeds a maximum with a circular key.
   * Expands the following macro tree of depth infinity:
   *
   *                      ${key} ---
   *                        |      |
   *                      ${key} ---
   */
  @Test(expected = InvalidMacroException.class)
  public void testCircularMacro() throws InvalidMacroException {
    Map<String, String> macroFunctionSubstitutions = ImmutableMap.<String, String>builder()
      .put("key", "${test(key)}")
      .build();
    assertSubstitution("${test(key)}", "", Collections.emptyMap(), macroFunctionSubstitutions);
  }

  /**
   * Tests simple macro syntax escaping.
   */
  @Test
  public void testSimpleMacroSyntaxEscaping() throws InvalidMacroException {
    Map<String, String> macroFunctionSubstitutions = ImmutableMap.<String, String>builder()
      .put("simpleEscape", "\\${test(\\${test(expansiveHostnameTree)})}")
      .build();
    assertSubstitution("${test(simpleEscape)}", "${test(${test(expansiveHostnameTree)})}",
                       Collections.emptyMap(), macroFunctionSubstitutions);
  }

  /**
   * Tests advanced macro syntax escaping
   * Expands the following macro tree of depth 2:
   *
   *                                ${test(advancedEscape)}
   *                                          |
   *                               ${test(lotsOfEscaping)}
   *                                          |
   *      ${test(simpleHostnameTree)${test(first)}${test(filename${test(fileTypeMacro))}
   */
  @Test
  public void testAdvancedMacroSyntaxEscaping() throws InvalidMacroException {
    Map<String, String> macroFunctionSubstiutions = ImmutableMap.<String, String>builder()
      .put("advancedEscape", "${test(lotsOfEscaping)}")
      .put("lotsOfEscaping", "\\${test(simpleHostnameTree)\\${test(first)}\\${test(filename\\${test(fileTypeMacro))}")
      .build();
    assertSubstitution("${test(advancedEscape)}",
                       "${test(simpleHostnameTree)${test(first)}${test(filename${test(fileTypeMacro))}",
                       Collections.emptyMap(), macroFunctionSubstiutions);
  }


  /**
   * Tests expansive use of macro syntax escaping.
   * Expands the following macro tree of depth 3:
   *
   *      ${test(${test(\${test(macroLiteral)\})\})}\${test(nothing)}${test(simplePath} -----------------
   *                                               |                                                    |
   *                                         ${test(match)})}                               ${test(nothing)}index.html
   *                                               |
   *           --- {test(dontEvaluate):${test(firstPortDigit)}0\${test-\${test(null)}\${\${\${nil ---
   *           |                                      |                                             |
   *   {test(dontEvaluate):                           8                                0${test-${test(null)}${${${nil
   *
   */
  @Test
  public void testExpansiveSyntaxEscaping() throws InvalidMacroException {
    Map<String, String> macroFunctionSubstiutions = ImmutableMap.<String, String>builder()
      .put("expansiveEscape", "${test(${test(\\${test(macroLiteral\\)\\})})}\\${test(nothing)${test(simplePath)}")
      .put("${test(macroLiteral)}", "match")
      .put("match", "{test(dontEvaluate):${test(firstPortDigit)}0\\${test-\\${test(null)}\\${\\${\\${nil")
      .put("simplePath", "index.html")
      .put("firstPortDigit", "8")
      .put("secondPortDigit", "0")
      .build();
    assertSubstitution("${test(expansiveEscape)}",
                       "{test(dontEvaluate):80${test-${test(null)}${${${nil${test(nothing)index.html",
                       Collections.emptyMap(), macroFunctionSubstiutions);
  }

  // Double escaping tests

  @Test
  public void testSimpleDoubleEscaping() throws InvalidMacroException {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      .put("filePathMacro", "executable.exe")
      .build();
    assertSubstitution("\\\\file\\\\path\\\\name\\\\${filePathMacro}", "\\file\\path\\name\\executable.exe", properties,
                       Collections.emptyMap());
  }

  /**
   * Tests for arguments that end with '\' before the closing ')'.
   */
  @Test
  public void testSimpleMacroFunctionDoubleEscaping() throws InvalidMacroException {
    Map<String, String> macroFunctionSubstitutions = ImmutableMap.<String, String>builder()
      .put("test\\", "password")
      .build();
    assertSubstitution("${test(test\\\\)}", "password", Collections.emptyMap(), macroFunctionSubstitutions);
  }

  /**
   * Tests for detection of trailing ')' in macro string.
   */
  @Test(expected = InvalidMacroException.class)
  public void testInvalidFunctionSyntaxEscaping() throws InvalidMacroException {
    Map<String, String> macroFunctionSubstitutions = ImmutableMap.<String, String>builder()
      .put("test\\)", "password")
      .build();
    assertSubstitution("${test(test\\\\))}", "password", Collections.emptyMap(), macroFunctionSubstitutions);
  }


  /**
   * Tests for escaping of both backslash and parenthesis
   */
  @Test
  public void testSimpleMacroFunctionEscapeAndDoubleEscape() throws InvalidMacroException {
    Map<String, String> macroFunctionSubstitutions = ImmutableMap.<String, String>builder()
      .put("test\\)", "password")
      .build();
    assertSubstitution("${test(test\\\\\\))}", "password", Collections.emptyMap(), macroFunctionSubstitutions);
  }

  /**
   * Tests for properties that end with '\' before the closing '}'.
   */
  @Test
  public void testSimplePropertyDoubleEscaping() throws InvalidMacroException {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      .put("test\\}", "password")
      .build();
    assertSubstitution("${test\\\\\\}}", "password", properties, Collections.emptyMap());
  }

  /**
   * Tests for escaping of both backslash and closing '}'.
   */
  @Test
  public void testSimplePropertyEscapeAndDoublEscape() throws InvalidMacroException {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      .put("test\\}", "password")
      .build();
    assertSubstitution("${test\\\\\\}}", "password", properties, Collections.emptyMap());
  }


  // Other macro tree tests

  /**
   * Tests a simple property tree expansion.
   * Expands the following macro tree of depth 2:
   *
   *                                ${simpleHostnameTree}
   *                                          |
   *           -------- ${simpleHostname}/${simplePath}:${simplePort} --------
   *           |                              |                              |
   *        localhost                     index.html                        80
   */
  @Test
  public void testSimplePropertyTree() {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      .put("simpleHostnameTree", "${simpleHostname}/${simplePath}:${simplePort}")
      .put("simpleHostname", "localhost")
      .put("simplePath", "index.html")
      .put("simplePort", "80")
      .build();
    assertSubstitution("${simpleHostnameTree}", "localhost/index.html:80", properties, new HashMap<>());
  }

  /**
   * Tests an advanced property tree expansion.
   * Expands the following macro tree of depth 4:
   *
   *                      ${advancedHostnameTree}
   *                                |
   *              --------- ${first}/${second} ---------------------
   *              |                                                |
   *          localhost                             ------ ${third}:${sixth} -----------
   *                                                |                                   |
   *                                ------- ${fourth}${fifth} -------                  80
   *                                |                               |
   *                              index                           .html
   */
  @Test
  public void testAdvancedPropertyTree() throws InvalidMacroException {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      .put("advancedHostnameTree", "${first}/${second}")
      .put("first", "localhost")
      .put("second", "${third}:${sixth}")
      .put("third", "${fourth}${fifth}")
      .put("fourth", "index")
      .put("fifth", ".html")
      .put("sixth", "80")
      .build();
    assertSubstitution("${advancedHostnameTree}", "localhost/index.html:80", properties, Collections.emptyMap());
  }

  /**
   * Tests an expansive property tree expansion.
   * Expands the following macro tree of depth 6:
   *
   *                              ${expansiveHostnameTree}
   *                                        |
   *                  ---------- ${hostname}/${path}:${port} -------------------
   *                 |                      |                                  |
   *               ${one}                 ${two}                        --- ${three} -------
   *                 |                      |                           |                  |
   *        ${host${hostScopeMacro}} ${filename${fileTypeMacro}} ${firstPortDigit} ${secondPortDigit}
   *                 |                      |                           |                  |
   *           ${host-local}          ${filename-html}                  8                  0
   *                 |                      |
   *  ${l}${o}${c}${a}${l}${hostSuffix}  index.html
   *    |   |   |   |   |       |
   *    l   o   c   a   l      host
   *
   */
  @Test
  public void testExpansivePropertyTree() throws InvalidMacroException {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      .put("expansiveHostnameTree", "${hostname}/${path}:${port}")
      .put("hostname", "${one}")
      .put("path", "${two}")
      .put("port", "${three}")
      .put("one", "${host${hostScopeMacro}}")
      .put("hostScopeMacro", "-local")
      .put("host-local", "${l}${o}${c}${a}${l}${hostSuffix}")
      .put("l", "l")
      .put("o", "o")
      .put("c", "c")
      .put("a", "a")
      .put("hostSuffix", "host")
      .put("two", "${filename${fileTypeMacro}}")
      .put("three", "${firstPortDigit}${secondPortDigit}")
      .put("filename", "index")
      .put("fileTypeMacro", "-html")
      .put("filename-html", "index.html")
      .put("filename-php", "index.php")
      .put("firstPortDigit", "8")
      .put("secondPortDigit", "0")
      .build();
    assertSubstitution("${expansiveHostnameTree}", "localhost/index.html:80", properties, Collections.emptyMap());
  }

  /**
   * See simple, advanced, and expansive tree tests for details.
   */
  @Test
  public void stressTestPropertyTree() throws InvalidMacroException {
    Map<String, String> properties = ImmutableMap.<String, String>builder()
      // simple hostname tree
      .put("simpleHostnameTree", "${simpleHostname}/${simplePath}:${simplePort}")
      .put("simpleHostname", "localhost")
      .put("simplePath", "index.html")
      .put("simplePort", "80")
      // advanced hostname tree
      .put("advancedHostnameTree", "${first}/${second}")
      .put("first", "localhost")
      .put("second", "${third}:${sixth}")
      .put("third", "${fourth}${fifth}")
      .put("fourth", "index")
      .put("fifth", ".html")
      .put("sixth", "80")
      // expansive hostname tree
      .put("expansiveHostnameTree", "${hostname}/${path}:${port}")
      .put("hostname", "${one}")
      .put("path", "${two}")
      .put("port", "${three}")
      .put("one", "${host${hostScopeMacro}}")
      .put("hostScopeMacro", "-local")
      .put("host-local", "${l}${o}${c}${a}${l}${hostSuffix}")
      .put("l", "l")
      .put("o", "o")
      .put("c", "c")
      .put("a", "a")
        .put("hostSuffix", "host")
        .put("two", "${filename${fileTypeMacro}}")
        .put("three", "${firstPortDigit}${secondPortDigit}")
        .put("filename", "index")
        .put("fileTypeMacro", "-html")
        .put("filename-html", "index.html")
        .put("filename-php", "index.php")
        .put("firstPortDigit", "8")
        .put("secondPortDigit", "0")
        .build();
    assertSubstitution("${simpleHostnameTree}${simpleHostnameTree}${simpleHostnameTree}"
            + "${advancedHostnameTree}${advancedHostnameTree}${advancedHostnameTree}"
            + "${expansiveHostnameTree}${expansiveHostnameTree}${expansiveHostnameTree}"
            + "${simpleHostnameTree}${advancedHostnameTree}${expansiveHostnameTree}",
        "localhost/index.html:80localhost/index.html:80localhost/index.html:80localhost/index.html:80"
            + "localhost/index.html:80localhost/index.html:80localhost/index.html:80localhost/index.html:80"
            + "localhost/index.html:80localhost/index.html:80localhost/index.html:80localhost/index.html:80",
        properties, new HashMap<>());
  }

  @Test
  public void testNoEscape() {
    MacroEvaluator evaluator = new TestMacroEvaluator(ImmutableMap.of("\\a\\b\\c\\", "123", "x", "xyz"),
                                                      ImmutableMap.of("xyz", "321"));
    MacroParser parser = new MacroParser(evaluator, MacroParserOptions.builder().setEscaping(false).build());
    Assert.assertEquals("123", parser.parse("${\\a\\b\\c\\}"));
    Assert.assertEquals("321", parser.parse("${test(${x})}"));
    Assert.assertEquals("\\321", parser.parse("\\${test(xyz)}"));
  }

  @Test
  public void testDisableLookups() {
    MacroEvaluator evaluator = new TestMacroEvaluator(Collections.emptyMap(), Collections.emptyMap());
    MacroParser parser = new MacroParser(evaluator, MacroParserOptions.builder().disableLookups().build());
    Assert.assertEquals("${key}", parser.parse("${key}"));
  }

  @Test
  public void testDisableFunctions() {
    MacroEvaluator evaluator = new TestMacroEvaluator(Collections.emptyMap(), Collections.emptyMap());
    MacroParser parser = new MacroParser(evaluator, MacroParserOptions.builder().disableFunctions().build());
    Assert.assertEquals("${test(key)}", parser.parse("${test(key)}"));
  }

  @Test
  public void testFunctionWhitelist() {
    MacroEvaluator evaluator = new TestMacroEvaluator(Collections.emptyMap(), ImmutableMap.of("key", "val"));
    MacroParser parser = new MacroParser(evaluator, MacroParserOptions.builder().setFunctionWhitelist("t").build());
    // $t(key) should get evaluated, but $test(key) should get skipped.
    Assert.assertEquals("${test(key)}val", parser.parse("${test(key)}${t(key)}"));
    Assert.assertEquals("val${test(key)}", parser.parse("${t(key)}${test(key)}"));
    Assert.assertEquals("${test(val)}", parser.parse("${test(${t(key)})}"));
  }

  @Test
  public void testSkipInvalidMacros() {
    MacroEvaluator evaluator = new TestMacroEvaluator(Collections.emptyMap(), Collections.emptyMap());
    MacroParser parser = new MacroParser(evaluator, MacroParserOptions.builder().skipInvalidMacros().build());
    Assert.assertEquals("${k1}", parser.parse("${k1}"));
    Assert.assertEquals("${test(key)}", parser.parse("${test(key)}"));
    Assert.assertEquals("abc${123}", parser.parse("abc${123}"));
  }

  @Test
  public void testSkipInvalidMacrosInMacroFunctions() {
    MacroEvaluator evaluator = new TestMacroEvaluator(Collections.emptyMap(), Collections.emptyMap(), true);
    MacroParser parser = new MacroParser(evaluator, MacroParserOptions.builder().skipInvalidMacros().build());

    // test macros in the macro function still get skipped correctly
    Assert.assertEquals("${test(${k1})}", parser.parse("${test(${k1})}"));
    Assert.assertEquals("${test(${k1${k2}})}", parser.parse("${test(${k1${k2}})}"));
    Assert.assertEquals("${test(${k1})}${t(${t1})}", parser.parse("${test(${k1})}${t(${t1})}"));
  }

  @Test
  public void testMacroParserMapSubstitutions() {
    Map<String, String> connectionProperties = ImmutableMap.of("k1", "v2", "k2", "${test(t1)}");
    MacroEvaluator evaluator = new TestMacroEvaluator(
      Collections.emptyMap(), Collections.singletonMap("t1", "{\"a\" : 1}"), false,
      Collections.singletonMap("connection", connectionProperties));

    MacroParser parser = new MacroParser(evaluator, MacroParserOptions.builder().setEscaping(false).build());

    Gson gson = new Gson();
    Map<String, String> expected = ImmutableMap.of("k1", "v2", "k2", "{\"a\" : 1}");
    Assert.assertEquals(expected, gson.fromJson(parser.parse("${testmap(connection)}"),
                                                new TypeToken<Map<String, String>>() { }.getType()));
  }

  // Testing util methods

  private static void assertContainsMacroParsing(String macro, boolean expected) {
    TrackingMacroEvaluator trackingMacroEvaluator = new TrackingMacroEvaluator();
    new MacroParser(trackingMacroEvaluator).parse(macro);
    Assert.assertEquals(trackingMacroEvaluator.hasMacro(), expected);
  }

  private static void assertSubstitution(String macro, String expected, Map<String, String> propertySubstitutions,
                                         Map<String, String> macroFunctionSubstitutions) {
    MacroEvaluator macroEvaluator = new TestMacroEvaluator(propertySubstitutions, macroFunctionSubstitutions);
    MacroParser macroParser = new MacroParser(macroEvaluator);
    Assert.assertEquals(expected, macroParser.parse(macro));
  }

  @Test
  public void testDoNotSkipInvalidMacrosInMacroFunctions() {
    MacroEvaluator evaluator = new TestMacroEvaluator(Collections.emptyMap(), Collections.emptyMap(), false);

    //TestMacroEvaluator will throw InvalidMacroException if macro function is other than 't' or 'test'
    // but skip invalid flag will suppress this exception.
    MacroParser parser = new MacroParser(evaluator, MacroParserOptions.builder().skipInvalidMacros().build());
    Assert.assertEquals("${oauthAccessToken(provider,credentials)}",
                        parser.parse("${oauthAccessToken(provider,credentials)}"));
    
    // If doNotSkipInvalidMacroForFunctions set has that macro, it will not skip validation and will throw Exception
    MacroParser parserWithDoNotSkipInvalidSet = new MacroParser(evaluator,
                                                                MacroParserOptions.builder().skipInvalidMacros()
                                                                  .setDoNotSkipInvalidMacroForFunctions(
                                                                    "oauthAccessToken", "oauth").build());
    boolean exceptionThrown = false;
    try {
      parserWithDoNotSkipInvalidSet.parse("${oauthAccessToken(provider,credentials)}");
    } catch (InvalidMacroException e) {
      exceptionThrown = true;
    }
    Assert.assertTrue(exceptionThrown);
  }

  @Test
  public void testNestedMacroErrorsDoNotReflectSubstitutedValues() {
    String secret = "MY_TOP_SECRET_VALUE";
    MacroEvaluator evaluator = new TestMacroEvaluator(
      Collections.emptyMap(), Collections.singletonMap("secret-key", secret));
    MacroParser parser = new MacroParser(evaluator, MacroParserOptions.builder().setEscaping(false).build());

    String[] payloads = new String[]{
      "${${test(secret-key)}}",
      "${test(${test(secret-key)})}",
      "${${test(secret-key)}",
      "${test(${test(secret-key)}}",
      "${test(${test(secret-key)}))}"
    };
    for (String payload : payloads) {
      try {
        parser.parse(payload);
        Assert.fail("Expected InvalidMacroException for payload: " + payload);
      } catch (InvalidMacroException e) {
        Assert.assertFalse("Message leaked secret for payload " + payload + ": " + e.getMessage(),
                           e.getMessage().contains(secret));
        Assert.assertNull("Cause should be null for payload " + payload, e.getCause());
      }
    }
  }

  @Test
  public void testNestedSecureMacroRejectedBeforeEvaluation() {
    String secret = "CANARY_SECRET_VALUE";
    int[] secureEvalCalls = new int[]{0};
    MacroEvaluator evaluator = new MacroEvaluator() {
      @Override
      public String lookup(String property) throws InvalidMacroException {
        if ("key_arg".equals(property)) {
          return "secret_key";
        }
        if ("indirect_secure".equals(property)) {
          return "${secure(secret_key)}";
        }
        throw new InvalidMacroException("Unknown property " + property);
      }

      @Override
      public String evaluate(String macroFunction, String... arguments)
          throws InvalidMacroException {
        if ("secure".equals(macroFunction)) {
          secureEvalCalls[0]++;
          if (arguments.length == 1 && "secret_key".equals(arguments[0])) {
            return secret;
          }
          throw new InvalidMacroException("Failed to resolve macro 'secure'.");
        }
        throw new InvalidMacroException("Unsupported macro " + macroFunction);
      }

      @Override
      public Map<String, String> evaluateMap(String macroFunction, String... arguments)
          throws InvalidMacroException {
        if ("conn".equals(macroFunction)) {
          return ImmutableMap.of("pw", "${secure(secret_key)}", "plain", "ok");
        }
        throw new InvalidMacroException("Unsupported map macro " + macroFunction);
      }

      @Override
      public MacroObjectType evaluateAs(String macroFunction) {
        return "conn".equals(macroFunction) ? MacroObjectType.MAP : MacroObjectType.STRING;
      }
    };

    // Studio-like options: escaping=false, skipInvalidMacros=true, whitelist={conn, secure}
    MacroParser studioParser = new MacroParser(
        evaluator,
        MacroParserOptions.builder()
            .setEscaping(false)
            .skipInvalidMacros()
            .setFunctionWhitelist("conn", "secure")
            .build());
    // Wrangler-like options: whitelist={secure}
    MacroParser wranglerParser = new MacroParser(
        evaluator,
        MacroParserOptions.builder()
            .setFunctionWhitelist("secure")
            .build());

    String[] nestedPayloads = new String[]{
      "${${secure(secret_key)}}",
      "${secure(${secure(secret_key)})}",
      "${${secure(secret_key)}",
      "${secure(${secure(secret_key)}}",
      "${secure(${secure(secret_key)}))}",
      "${unknownFunc(${secure(secret_key)})}",
      "${outer({\"a\":1}, ${secure(secret_key)})}",
      "${unknownFunc(${indirect_secure})}"
    };

    for (MacroParser parser : new MacroParser[]{studioParser, wranglerParser}) {
      for (String payload : nestedPayloads) {
        secureEvalCalls[0] = 0;
        try {
          parser.parse(payload);
          Assert.fail("Expected InvalidMacroException for payload: " + payload);
        } catch (InvalidMacroException e) {
          Assert.assertEquals("Macro 'secure' cannot be nested inside another macro.",
                              e.getMessage());
          Assert.assertEquals("secure evaluator must not be invoked for nested payload: " + payload,
                              0, secureEvalCalls[0]);
        }
      }
    }

    // Nested ${conn(...)} is rejected before invoking either conn or secure.
    secureEvalCalls[0] = 0;
    try {
      studioParser.parse("${unknownFunc(${conn(my_conn)})}");
      Assert.fail("Expected InvalidMacroException for nested conn macro");
    } catch (InvalidMacroException e) {
      Assert.assertEquals("Macro 'conn' cannot be nested inside another macro.", e.getMessage());
      Assert.assertEquals(0, secureEvalCalls[0]);
    }

    // Valid non-nested uses of ${secure(...)} continue to work normally.
    Assert.assertEquals(secret, studioParser.parse("${secure(secret_key)}"));
    Assert.assertEquals("${logicalStartTime(yyyy-MM-dd)}/" + secret,
                        studioParser.parse("${logicalStartTime(yyyy-MM-dd)}/${secure(secret_key)}"));
    Assert.assertEquals("{\"pw\":\"" + secret + "\"}",
                        studioParser.parse("{\"pw\":\"${secure(secret_key)}\"}"));
    Assert.assertEquals(secret, studioParser.parse("${secure(${key_arg})}"));
    Assert.assertTrue(studioParser.parse("${conn(my_conn)}").contains(secret));
    // Non-evaluating whitelist (e.g., deploy-time conn-only) leaves nested secure untouched.
    MacroParser connOnlyParser = new MacroParser(
        evaluator, MacroParserOptions.builder().setFunctionWhitelist("conn").build());
    Assert.assertEquals("${unknownFunc(${secure(secret_key)})}",
                        connOnlyParser.parse("${unknownFunc(${secure(secret_key)})}"));
  }

  /**
   * Evaluator for the review regression tests. Records every evaluator call so tests can assert
   * that a secret never reaches another macro function.
   */
  private static final class RecordingEvaluator implements MacroEvaluator {
    private static final String SECRET = "S3CR3T_VALUE";
    private static final String TOKEN = "FAKE_OAUTH_TOKEN_VALUE";
    private final List<String> calls = new ArrayList<>();
    private final Map<String, String> secrets = new HashMap<>(
        ImmutableMap.<String, String>builder()
            .put("k", SECRET)
            .put("braced", "pa${ss}word")
            .put("undef", "pa${undef}word")
            .put("unclosed", "pa${unclosed")
            .put("defined", "pa${path}word")
            .put("with_paren", "secret)tail")
            .put("trailing_dollar", "myPass$")
            .put("json_secret", "{\"a\":1}")
            .put("leading_close_brace", "}secret")
            .build());

    @Override
    public String lookup(String property) throws InvalidMacroException {
      calls.add("lookup:" + property);
      switch (property) {
        case "path":
          return "2026/11";
        case "my_prop_{":
          return "braced-prop";
        case "dollar":
          return "$";
        case "long_prefix":
          return "x";
        case "p":
          return "very-long-replacement";
        case "nullProp":
          return null;
        case "pw_unclosed":
          return "${secure(unclosed)}";
        case "pw_trailing_dollar":
          return "${secure(trailing_dollar)}";
        case "pw_json":
          return "${secure(json_secret)}";
        case "bad_nested":
          return "${missing}";
        case "bad_nested_func":
          return "${foo(x)}";
        case "bad_nested_unclosed_brace":
          return "${foo(x";
        case "bad_nested_unclosed_paren":
          return "${foo(x}";
        case "bad_nested_extra_paren":
          return "${foo(x))}";
        case "loop":
          return "${loop}-" + SECRET;
        default:
          throw new InvalidMacroException("Argument '" + property + "' is not defined.");
      }
    }

    @Override
    public String evaluate(String macroFunction, String... arguments) throws InvalidMacroException {
      calls.add(macroFunction + ":" + String.join(",", arguments));
      if ("secure".equals(macroFunction)) {
        String value = secrets.get(arguments[0]);
        if (value == null) {
          throw new InvalidMacroException("Failed to resolve macro 'secure'.");
        }
        return value;
      }
      if ("oauthAccessToken".equals(macroFunction)) {
        return TOKEN;
      }
      if ("logicalStartTime".equals(macroFunction)) {
        return "2026-12-01";
      }
      throw new InvalidMacroException("Unsupported macro function '" + macroFunction + "'.");
    }

    @Override
    public Map<String, String> evaluateMap(String macroFunction, String... arguments)
        throws InvalidMacroException {
      calls.add(macroFunction + "(map):" + String.join(",", arguments));
      if ("oauth".equals(macroFunction)) {
        if (arguments.length == 2 && "crafted".equals(arguments[0])) {
          return Collections.singletonMap("${conn(", "${secure(k)})}");
        }
        if (arguments.length == 2 && "literal_macro".equals(arguments[0])) {
          return ImmutableMap.of("accessToken", "tok${unclosed", "instanceURL", "${secure(k)}");
        }
        return ImmutableMap.of("accessToken", TOKEN, "tokenType", "Bearer");
      }
      if ("conn".equals(macroFunction) && arguments.length == 1) {
        switch (arguments[0]) {
          case "crafted_conn":
            return Collections.singletonMap("${conn(", "${secure(k)})}");
          case "crafted_open_paren":
            return Collections.singletonMap("${(", "${secure(k)}");
          case "crafted_foo":
            return Collections.singletonMap("${foo(", "${secure(k)})}");
          case "crafted_secure":
            return Collections.singletonMap("${secure(", "${secure(k)})}");
          case "self":
            return Collections.singletonMap("loop", "${conn(self)}");
          case "plain_conn":
            return ImmutableMap.of("user", "alice", "password", "plaintext-pw");
          default:
            return Collections.singletonMap("project", "p");
        }
      }
      return Collections.singletonMap("project", "p");
    }

    @Override
    public MacroObjectType evaluateAs(String macroFunction) {
      return ("conn".equals(macroFunction) || "oauth".equals(macroFunction))
          ? MacroObjectType.MAP : MacroObjectType.STRING;
    }

    private boolean secretPassedToAnotherFunction() {
      return calls.stream().anyMatch(c -> !c.startsWith("secure:") && !c.startsWith("oauth")
          && (c.contains(SECRET) || c.contains(TOKEN)));
    }
  }

  private static MacroParser studioParser(MacroEvaluator evaluator) {
    return new MacroParser(evaluator, MacroParserOptions.builder()
        .setEscaping(false)
        .skipInvalidMacros()
        .setFunctionWhitelist("conn", "secure", "oauth", "oauthAccessToken")
        .build());
  }

  private static void assertRejectedWithoutLeak(MacroParser parser, RecordingEvaluator evaluator,
                                                String payload) {
    try {
      String result = parser.parse(payload);
      Assert.fail("Expected InvalidMacroException for " + payload + " but got " + result);
    } catch (InvalidMacroException e) {
      Assert.assertFalse("Message leaked a secret for " + payload,
                         e.getMessage().contains(RecordingEvaluator.SECRET)
                           || e.getMessage().contains(RecordingEvaluator.TOKEN));
      Assert.assertNull(e.getCause());
    }
    Assert.assertFalse("Secret reached another macro function for " + payload + ": "
                         + evaluator.calls, evaluator.secretPassedToAnotherFunction());
  }

  @Test
  public void testStrayBraceCannotSmuggleSensitiveValueIntoOuterMacro() {
    String[] payloads = {
      "${conn(}${secure(k)})}",
      "${foo(}${secure(k)})}",
      "${foo(}${oauthAccessToken(p,c)})}",
      "${conn(}x${secure(k)}y)}",
      "${conn{(}}${secure(k)})}",
      "${foo{(}}${secure(k)}",
      "${foo{(}}${secure(with_paren)}"
    };
    for (String payload : payloads) {
      RecordingEvaluator evaluator = new RecordingEvaluator();
      assertRejectedWithoutLeak(studioParser(evaluator), evaluator, payload);
      Assert.assertTrue("Sensitive evaluator must not run for " + payload + ": " + evaluator.calls,
                        evaluator.calls.isEmpty());
      RecordingEvaluator defaultEvaluator = new RecordingEvaluator();
      assertRejectedWithoutLeak(new MacroParser(defaultEvaluator), defaultEvaluator, payload);
      Assert.assertTrue("Sensitive evaluator must not run for " + payload + ": "
                          + defaultEvaluator.calls, defaultEvaluator.calls.isEmpty());
    }
  }

  @Test
  public void testOauthMacrosCannotBeNested() {
    String[] payloads = {
      "${conn(${oauthAccessToken(p,c)})}",
      "${secure(${oauthAccessToken(p,c)})}",
      "${foo(${oauthAccessToken(p,c)})}",
      "${foo(${oauth(p,c)})}",
      "${conn(${oauth(p,c)})}",
      "${${oauthAccessToken(p,c)}}",
      "${${oauth(p,c)}}"
    };
    for (String payload : payloads) {
      RecordingEvaluator evaluator = new RecordingEvaluator();
      assertRejectedWithoutLeak(studioParser(evaluator), evaluator, payload);
      Assert.assertTrue("oauth evaluator must not run for " + payload,
                        evaluator.calls.stream().noneMatch(c -> c.startsWith("oauth")));
    }
    // Top-level OAuth macros keep working (oauth evaluates as MAP, oauthAccessToken as STRING).
    Assert.assertEquals(RecordingEvaluator.TOKEN,
                        studioParser(new RecordingEvaluator()).parse("${oauthAccessToken(p,c)}"));
    String oauthJson = studioParser(new RecordingEvaluator()).parse("${oauth(p,c)}");
    Map<String, String> parsedOauth = new Gson().fromJson(
        oauthJson, new TypeToken<Map<String, String>>() { }.getType());
    Assert.assertEquals(RecordingEvaluator.TOKEN, parsedOauth.get("accessToken"));
    Assert.assertEquals("Bearer", parsedOauth.get("tokenType"));
  }

  @Test
  public void testPlaintextConnectionCannotBeNested() {
    String[] payloads = {
      "${secure(${conn(plain_conn)})}",
      "${foo(${conn(plain_conn)})}",
      "${${conn(plain_conn)}}"
    };
    for (String payload : payloads) {
      RecordingEvaluator evaluator = new RecordingEvaluator();
      try {
        studioParser(evaluator).parse(payload);
        Assert.fail("Expected InvalidMacroException for " + payload);
      } catch (InvalidMacroException e) {
        Assert.assertEquals("Macro 'conn' cannot be nested inside another macro.", e.getMessage());
      }
      Assert.assertTrue("conn evaluator must not run for " + payload + ": " + evaluator.calls,
                        evaluator.calls.isEmpty());
    }
  }

  @Test
  public void testMapMacroDoesNotReparseJsonAndRespectsMaxDepth() {
    for (String connName : new String[]{"crafted_conn", "crafted_foo", "crafted_secure"}) {
      RecordingEvaluator evaluator = new RecordingEvaluator();
      String result = studioParser(evaluator).parse("${conn(" + connName + ")}");
      Assert.assertTrue(result.contains(RecordingEvaluator.SECRET));
      Assert.assertFalse("Secret reached another macro function: " + evaluator.calls,
                         evaluator.secretPassedToAnotherFunction());
      Assert.assertEquals("conn(map) should only be called once for " + connName,
                          1, evaluator.calls.stream().filter(c -> c.startsWith("conn(map):")).count());

      // A left-hand sibling resetting startPos must also not re-parse the serialized map JSON.
      RecordingEvaluator siblingEvaluator = new RecordingEvaluator();
      String siblingResult = studioParser(siblingEvaluator).parse("${path}-${conn(" + connName + ")}");
      Assert.assertTrue(siblingResult.startsWith("2026/11-"));
      Assert.assertTrue(siblingResult.contains(RecordingEvaluator.SECRET));
      Assert.assertFalse("Secret reached another macro function with sibling: "
                           + siblingEvaluator.calls, siblingEvaluator.secretPassedToAnotherFunction());
    }

    // External MAP-typed oauth responses must NOT recursively parse map values (prevents macro
    // injection from external OAuth providers and preserves tokens containing literal "${").
    RecordingEvaluator oauthEvaluator = new RecordingEvaluator();
    String oauthResult = studioParser(oauthEvaluator).parse("${oauth(crafted,cred)}");
    Assert.assertTrue(oauthResult.contains("${secure(k)}"));
    Assert.assertFalse(oauthResult.contains(RecordingEvaluator.SECRET));
    Assert.assertTrue("oauth must not invoke secure evaluator: " + oauthEvaluator.calls,
                      oauthEvaluator.calls.stream().noneMatch(c -> c.startsWith("secure:")));

    RecordingEvaluator oauthLiteralEval = new RecordingEvaluator();
    String oauthLiteral = studioParser(oauthLiteralEval).parse("${path}-${oauth(literal_macro,cred)}");
    Assert.assertTrue(oauthLiteral.startsWith("2026/11-"));
    Assert.assertTrue(oauthLiteral.contains("tok${unclosed"));
    Assert.assertTrue(oauthLiteral.contains("${secure(k)}"));
    Assert.assertFalse(oauthLiteral.contains(RecordingEvaluator.SECRET));
    Assert.assertTrue("oauth must not invoke secure evaluator: " + oauthLiteralEval.calls,
                      oauthLiteralEval.calls.stream().noneMatch(c -> c.startsWith("secure:")));

    // Self-referencing connection hits MAX_SUBSTITUTION_DEPTH instead of StackOverflowError.
    RecordingEvaluator cycleEvaluator = new RecordingEvaluator();
    try {
      studioParser(cycleEvaluator).parse("${conn(self)}");
      Assert.fail("Expected InvalidMacroException for self-referencing connection");
    } catch (InvalidMacroException e) {
      Assert.assertEquals("Failed substituting macro, expansion exceeded 10 levels.", e.getMessage());
    }
  }

  @Test
  public void testNullSubstitutionWithRightHandSensitiveSiblingSanitizesError() {
    // Standalone null substitution keeps the original diagnostic.
    assertErrorMessage("${nullProp}", "Unable to substitute macro in string ${nullProp}.");

    // With a right-hand sensitive sibling already substituted, str is omitted from the error.
    try {
      new MacroParser(new RecordingEvaluator()).parse("${nullProp}-${secure(k)}");
      Assert.fail("Expected InvalidMacroException for null substitution with sensitive sibling");
    } catch (InvalidMacroException e) {
      Assert.assertEquals("Unable to substitute macro.", e.getMessage());
      Assert.assertFalse(e.getMessage().contains(RecordingEvaluator.SECRET));
    }
  }

  @Test
  public void testHasEnclosingMacroGrammarAndEscaping() {
    // Valid siblings whose left-hand macro contains '(' or '{' inside arguments or property names.
    Assert.assertEquals("2026-12-01/" + RecordingEvaluator.SECRET,
                        new MacroParser(new RecordingEvaluator()).parse(
                            "${logicalStartTime('('yyyy)}/${secure(k)}"));
    Assert.assertEquals("${foo({)}/" + RecordingEvaluator.SECRET,
                        studioParser(new RecordingEvaluator()).parse(
                            "${foo({)}/${secure(k)}"));
    Assert.assertEquals("braced-prop/" + RecordingEvaluator.SECRET,
                        new MacroParser(new RecordingEvaluator()).parse(
                            "${my_prop_{}/${secure(k)}"));

    // escaping = true: escaped "\${" is literal text, not an enclosing macro.
    MacroParser escapingParser = new MacroParser(new RecordingEvaluator(),
                                                 MacroParserOptions.builder().setEscaping(true).build());
    Assert.assertEquals("${outer(" + RecordingEvaluator.SECRET + ")}",
                        escapingParser.parse("\\${outer(${secure(k)})}"));
    // Escaped '\)' inside an argument list does not prematurely close the argument list.
    MacroParser escapingSkipParser = new MacroParser(new RecordingEvaluator(),
                                                     MacroParserOptions.builder()
                                                         .setEscaping(true)
                                                         .skipInvalidMacros()
                                                         .setFunctionWhitelist("secure")
                                                         .build());
    Assert.assertEquals("${foo())}" + RecordingEvaluator.SECRET,
                        escapingSkipParser.parse("${foo(\\))}${secure(k)}"));

    // Doubly escaped "\\${" and escaped "\}" still count as an enclosing macro.
    for (String payload : new String[]{
      "\\\\${outer(${secure(k)})}",
      "${foo\\}bar${secure(k)}}"
    }) {
      RecordingEvaluator evaluator = new RecordingEvaluator();
      MacroParser parser = new MacroParser(evaluator,
                                           MacroParserOptions.builder().setEscaping(true).build());
      assertRejectedWithoutLeak(parser, evaluator, payload);
      Assert.assertTrue("secure evaluator must not run for " + payload, evaluator.calls.isEmpty());
    }
  }

  @Test
  public void testCheckSubstitutedSpansAndDeltaShift() {
    // Dollar-splitting bypasses hasEnclosingMacro (left macro is closed) and shifts the sensitive
    // span by delta != 0; checkSubstitutedSpans must still reject the outer macro.
    String[] smugglingPayloads = {
      "${dollar}{foo(${secure(k)})}",
      "${dollar}{${secure(k)}}"
    };
    for (String payload : smugglingPayloads) {
      for (boolean studio : new boolean[]{true, false}) {
        RecordingEvaluator evaluator = new RecordingEvaluator();
        MacroParser parser = studio ? studioParser(evaluator) : new MacroParser(evaluator);
        try {
          parser.parse(payload);
          Assert.fail("Expected InvalidMacroException for " + payload);
        } catch (InvalidMacroException e) {
          Assert.assertEquals("Values of sensitive macros cannot be used inside another macro.",
                              e.getMessage());
          Assert.assertFalse(e.getMessage().contains(RecordingEvaluator.SECRET));
          Assert.assertNull(e.getCause());
        }
        Assert.assertFalse("Secret reached another macro function for " + payload,
                           evaluator.secretPassedToAnotherFunction());
      }
    }

    // Positive and negative span shifts preserve adjacent sensitive values cleanly.
    Assert.assertEquals("x-" + RecordingEvaluator.SECRET,
                        new MacroParser(new RecordingEvaluator()).parse("${long_prefix}-${secure(k)}"));
    Assert.assertEquals("very-long-replacement-" + RecordingEvaluator.SECRET,
                        new MacroParser(new RecordingEvaluator()).parse("${p}-${secure(k)}"));
  }

  @Test
  public void testDepthSanitizationAndMaxDepthRedaction() {
    assertErrorMessage("${bad_nested}", "Failed to resolve macro argument.");
    assertErrorMessage("${bad_nested_func}", "Failed to resolve nested macro.");
    assertErrorMessage("${bad_nested_unclosed_brace}", "Could not find enclosing '}' for macro.");
    assertErrorMessage("${bad_nested_unclosed_paren}",
                       "Could not find enclosing ')' for macro arguments.");
    assertErrorMessage("${bad_nested_extra_paren}",
                       "Macro arguments have extra invalid trailing ')'.");

    try {
      new MacroParser(new RecordingEvaluator()).parse("${loop}");
      Assert.fail("Expected InvalidMacroException for macro expansion loop");
    } catch (InvalidMacroException e) {
      Assert.assertEquals("Failed substituting macro, expansion exceeded 10 levels.", e.getMessage());
      Assert.assertFalse(e.getMessage().contains(RecordingEvaluator.SECRET));
    }
  }

  @Test
  public void testSiblingMacroErrorsKeepOriginalDiagnostics() {
    assertErrorMessage("gs://${bucket}/${path}", "Argument 'bucket' is not defined.");
    assertErrorMessage("gs://${path}/${bucket}", "Argument 'bucket' is not defined.");
    assertErrorMessage("${secure(missing)}-${path}", "Failed to resolve macro 'secure'.");
    assertErrorMessage("${path}-${secure(missing)}", "Failed to resolve macro 'secure'.");
    // Errors from macros that consume a substituted value stay sanitized.
    assertErrorMessage("${${path}}", "Failed to resolve macro argument.");
    assertErrorMessage("${foo(${path})}", "Failed to resolve nested macro.");
  }

  private static void assertErrorMessage(String payload, String expected) {
    try {
      new MacroParser(new RecordingEvaluator()).parse(payload);
      Assert.fail("Expected InvalidMacroException for " + payload);
    } catch (InvalidMacroException e) {
      Assert.assertEquals("Unexpected message for " + payload, expected, e.getMessage());
    }
  }

  @Test
  public void testSensitiveValueContainingMacroSyntaxIsNotRejected() {
    // Resolved sensitive values are not recursively parsed under either skipInvalid mode.
    for (MacroParser parser : new MacroParser[]{
      studioParser(new RecordingEvaluator()),
      new MacroParser(new RecordingEvaluator())
    }) {
      Assert.assertEquals("pa${ss}word", parser.parse("${secure(braced)}"));
      Assert.assertEquals("pa${undef}word", parser.parse("${secure(undef)}"));
      Assert.assertEquals("pa${unclosed", parser.parse("${secure(unclosed)}"));
      Assert.assertEquals("pa${path}word", parser.parse("${secure(defined)}"));
      Assert.assertEquals("2026/11-pa${unclosed", parser.parse("${path}-${secure(unclosed)}"));
      Assert.assertEquals("{\"p\":\"2026/11\",\"s\":\"pa${unclosed\"}",
                          parser.parse("{\"p\":\"${path}\",\"s\":\"${secure(unclosed)}\"}"));
    }
    Assert.assertEquals("a-2026/11-" + RecordingEvaluator.SECRET,
                        studioParser(new RecordingEvaluator()).parse("a-${path}-${secure(k)}"));
    Assert.assertEquals("{\"pw\":\"" + RecordingEvaluator.SECRET + "\"}",
                        studioParser(new RecordingEvaluator()).parse("{\"pw\":\"${secure(k)}\"}"));
  }

  @Test
  public void testEvaluationBudgetBoundariesAndEscapedLinearScan() throws InvalidMacroException {
    MacroEvaluator mapLookup = new MacroEvaluator() {
      @Override
      public String lookup(String property) {
        if ("a".equals(property)) {
          return "12345";
        }
        if ("big".equals(property)) {
          return Strings.repeat("x", 15);
        }
        return "";
      }

      @Override
      public String evaluate(String macroFunction, String... arguments) {
        return "";
      }

      @Override
      public MacroObjectType evaluateAs(String macroFunction) {
        return "mapfn".equals(macroFunction) ? MacroObjectType.MAP : MacroObjectType.STRING;
      }

      @Override
      public Map<String, String> evaluateMap(String macroFunction, String... arguments) {
        return ImmutableMap.of("k1", "${a}", "k2", "${a}");
      }
    };

    // 1. parse(null) returns null with non-null budget
    MacroParser nullParser = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(0, 0, 0L));
    Assert.assertNull(nullParser.parse(null));

    // 2. Exact substitution boundary: max=2 passes, max=2 with 3 macros throws
    MacroParser subOk = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(2, 100, 1000L));
    Assert.assertEquals("12345-12345", subOk.parse("${a}-${a}"));

    MacroParser subFail = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(2, 100, 1000L));
    try {
      subFail.parse("${a}-${a}-${a}");
      Assert.fail("Expected BudgetExceededException for 3 substitutions when max=2");
    } catch (MacroParser.BudgetExceededException expected) {
      // expected
    }

    // 3. Exact expanded-growth boundary: "${big}" (len 6) + growth 9 = 15 passes; growth 8 fails
    MacroParser growthOk = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(10, 9, 1000L));
    Assert.assertEquals(Strings.repeat("x", 15), growthOk.parse("${big}"));

    MacroParser growthFail = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(10, 8, 1000L));
    try {
      growthFail.parse("${big}");
      Assert.fail("Expected BudgetExceededException when growth exceeds maxExpandedGrowth");
    } catch (MacroParser.BudgetExceededException expected) {
      // expected
    }

    MacroParser combinedGrowthOk = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(10, 9, 1000L));
    Assert.assertEquals(Strings.repeat("x", 15) + "-12345",
        combinedGrowthOk.parse("${big}-12345"));
    MacroParser combinedGrowthFail = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(10, 8, 1000L));
    try {
      combinedGrowthFail.parse("${big}-12345");
      Assert.fail("Expected BudgetExceededException when resultingLength exceeds the limit");
    } catch (MacroParser.BudgetExceededException expected) {
      // expected
    }

    // 4. Exact cumulative copied-chars boundary: "${a}-${a}" copies 10 + 11 = 21 chars
    MacroParser charsOk = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(10, 100, 21L));
    Assert.assertEquals("12345-12345", charsOk.parse("${a}-${a}"));

    MacroParser charsFail = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(10, 100, 20L));
    try {
      charsFail.parse("${a}-${a}");
      Assert.fail("Expected BudgetExceededException when totalCharsCopied exceeds limit");
    } catch (MacroParser.BudgetExceededException expected) {
      // expected
    }

    // 5. MAP macro shares EvaluationBudget across map value parses and does not swallow overflow
    MacroParser mapFail = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(1, 100, 1000L));
    try {
      mapFail.parse("${mapfn(x)}");
      Assert.fail("Expected BudgetExceededException from MAP macro exceeding substitution cap");
    } catch (MacroParser.BudgetExceededException expected) {
      // expected
    }

    // 6. Many escaped "${" sequences scan linearly without quadratic substring copying
    String escaped = Strings.repeat("\\${", 50_000);
    MacroParser escapedParser = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(10, 100, 1000L));
    Assert.assertEquals(Strings.repeat("${", 50_000), escapedParser.parse(escaped));

    // 7. Long backslash run before a macro scans linearly in hasEnclosingMacro
    String backslashRun = Strings.repeat("\\", 100_000) + "${a}";
    MacroParser backslashParser = new MacroParser(mapLookup, MacroParserOptions.DEFAULT,
        new MacroParser.EvaluationBudget(10, 100, 200_000L));
    Assert.assertEquals(Strings.repeat("\\", 50_000) + "12345", backslashParser.parse(backslashRun));
  }

  @Test
  public void testSyntaxErrorsNeverEchoInputOrSecondPassSecrets() {
    // Pass 1 (Studio validation: escaping=false, skipInvalid=true) followed by Pass 2 (fresh parser
    // at depth=0, spans=[]): syntax errors must never echo resolved secrets.
    MacroParser pass1 = studioParser(new RecordingEvaluator());
    MacroParser pass2Default = new MacroParser(new RecordingEvaluator());
    MacroParser pass2NoEscape = new MacroParser(new RecordingEvaluator(),
                                                MacroParserOptions.builder().setEscaping(false).build());

    // Repro 1: crafted connection key {"${(": "${secure(k)}"}
    String resolvedConn = pass1.parse("${conn(crafted_open_paren)}");
    Assert.assertTrue(resolvedConn.contains(RecordingEvaluator.SECRET));
    for (MacroParser pass2 : new MacroParser[]{pass2Default, pass2NoEscape}) {
      try {
        pass2.parse(resolvedConn);
        Assert.fail("Expected InvalidMacroException on Pass 2 for crafted connection JSON");
      } catch (InvalidMacroException e) {
        Assert.assertEquals("Could not find enclosing ')' for macro arguments.", e.getMessage());
        Assert.assertFalse(e.getMessage().contains(RecordingEvaluator.SECRET));
      }
    }

    // Repro 2: secret containing literal "${"
    String resolvedUnclosed = pass1.parse("${secure(unclosed)}");
    Assert.assertEquals("pa${unclosed", resolvedUnclosed);
    try {
      pass2Default.parse(resolvedUnclosed);
      Assert.fail("Expected InvalidMacroException on Pass 2 for secret containing '${'");
    } catch (InvalidMacroException e) {
      Assert.assertEquals("Could not find enclosing '}' for macro.", e.getMessage());
      Assert.assertFalse(e.getMessage().contains("pa${unclosed"));
    }

    // Repro 3: "${x\}" + "${secure(k)}" resolved under escaping=false then re-parsed under escaping=true
    String resolvedEscapedBrace = pass1.parse("${x\\}${secure(k)}");
    Assert.assertTrue(resolvedEscapedBrace.contains(RecordingEvaluator.SECRET));
    try {
      pass2Default.parse(resolvedEscapedBrace);
      Assert.fail("Expected InvalidMacroException on Pass 2 with escaping=true");
    } catch (InvalidMacroException e) {
      Assert.assertEquals("Could not find enclosing '}' for macro.", e.getMessage());
      Assert.assertFalse(e.getMessage().contains(RecordingEvaluator.SECRET));
    }

    // Top-level extra trailing ')' also drops raw macro text.
    assertErrorMessage("${foo(secret_val))}", "Macro arguments have extra invalid trailing ')'.");
  }

  @Test
  public void testIndirectSensitiveLookupRetainsOpaqueSpan() {
    for (MacroParser parser : new MacroParser[]{
      studioParser(new RecordingEvaluator()),
      new MacroParser(new RecordingEvaluator())
    }) {
      Assert.assertEquals("pa${unclosed", parser.parse("${pw_unclosed}"));
      Assert.assertEquals("{\"p\":\"2026/11\",\"s\":\"pa${unclosed\"}",
                          parser.parse("{\"p\":\"${path}\",\"s\":\"${pw_unclosed}\"}"));
      Assert.assertEquals("myPass${literal}", parser.parse("${pw_trailing_dollar}{literal}"));
      Assert.assertEquals("${\"a\":1}", parser.parse("$${pw_json}"));
    }
    // Dollar-splitting against an indirect sensitive lookup is still rejected.
    RecordingEvaluator evaluator = new RecordingEvaluator();
    assertRejectedWithoutLeak(new MacroParser(evaluator), evaluator, "${dollar}{${pw_unclosed}}");
  }

  @Test
  public void testDollarBeforeOpaqueSpanAndDollarSplittingOracles() {
    // "$${conn(...)}" and "$${secure(json)}" must not treat "${" straddling "$" + opaque "{" as a macro.
    for (MacroParser parser : new MacroParser[]{
      studioParser(new RecordingEvaluator()),
      new MacroParser(new RecordingEvaluator())
    }) {
      String dollarConn = parser.parse("$${conn(plain_conn)}");
      Assert.assertTrue(dollarConn.startsWith("${"));
      Assert.assertTrue(dollarConn.contains("plaintext-pw"));

      String siblingDollarConn = parser.parse("${path}-$${conn(plain_conn)}");
      Assert.assertTrue(siblingDollarConn.startsWith("2026/11-${"));
      Assert.assertTrue(siblingDollarConn.contains("plaintext-pw"));

      Assert.assertEquals("${\"a\":1}", parser.parse("$${secure(json_secret)}"));
      Assert.assertEquals("$" + RecordingEvaluator.SECRET, parser.parse("$${secure(k)}"));
    }

    // Dollar-splitting must not expose different errors based on whether a secret contains '}' / ')'
    // or starts with '}'.
    String[] braceOraclePayloads = {
      "${dollar}{${secure(k)}",
      "${dollar}{${secure(leading_close_brace)}",
      "${dollar}{${secure(k)}}"
    };
    for (String payload : braceOraclePayloads) {
      for (boolean studio : new boolean[]{true, false}) {
        RecordingEvaluator evaluator = new RecordingEvaluator();
        MacroParser parser = studio ? studioParser(evaluator) : new MacroParser(evaluator);
        try {
          parser.parse(payload);
          Assert.fail("Expected SensitiveMacroException for " + payload);
        } catch (InvalidMacroException e) {
          Assert.assertEquals("Values of sensitive macros cannot be used inside another macro.",
                              e.getMessage());
        }
      }
    }

    String[] parenOraclePayloads = {
      "${dollar}{foo(}${secure(k)}",
      "${dollar}{foo(}${secure(with_paren)}"
    };
    for (String payload : parenOraclePayloads) {
      RecordingEvaluator evaluator = new RecordingEvaluator();
      try {
        studioParser(evaluator).parse(payload);
        Assert.fail("Expected SensitiveMacroException for " + payload);
      } catch (InvalidMacroException e) {
        Assert.assertEquals("Values of sensitive macros cannot be used inside another macro.",
                            e.getMessage());
      }
    }
  }
}
