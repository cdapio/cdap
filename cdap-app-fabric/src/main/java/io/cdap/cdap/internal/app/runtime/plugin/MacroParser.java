/*
 * Copyright © 2016-2019 Cask Data, Inc.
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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.gson.Gson;
import io.cdap.cdap.api.macro.InvalidMacroException;
import io.cdap.cdap.api.macro.MacroEvaluator;
import io.cdap.cdap.api.macro.MacroParserOptions;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * Provides a parser to validate the syntax of and evaluate macros.
 */
public class MacroParser {

  private static final Pattern ARGUMENT_DELIMITER = Pattern.compile(",");
  private static final int MAX_SUBSTITUTION_DEPTH = 10;
  // Macro functions whose values may contain secrets or credentials. They may not be nested inside
  // other macros, and their resolved values may not become part of any other macro expression.
  private static final Set<String> SENSITIVE_FUNCTIONS =
      ImmutableSet.of("secure", "oauth", "oauthAccessToken", "conn");
  private static final Gson GSON = new Gson();

  private final MacroEvaluator macroEvaluator;
  private final boolean escapingEnabled;
  private final boolean lookupsEnabled;
  private final boolean functionsEnabled;
  private final boolean skipInvalid;
  private final Set<String> functionWhitelist;
  private final Set<String> doNotSkipInvalidMacroForFunctions;
  @Nullable
  private final EvaluationBudget budget;

  public MacroParser(MacroEvaluator macroEvaluator) {
    this(macroEvaluator, MacroParserOptions.DEFAULT);
  }

  public MacroParser(MacroEvaluator macroEvaluator, MacroParserOptions options) {
    this(macroEvaluator, options, null);
  }

  MacroParser(MacroEvaluator macroEvaluator, MacroParserOptions options,
      @Nullable EvaluationBudget budget) {
    this.macroEvaluator = macroEvaluator;
    this.escapingEnabled = options.isEscapingEnabled();
    this.lookupsEnabled = options.shouldEvaluateLookups();
    this.functionsEnabled = options.shouldEvaluateFunctions();
    this.functionWhitelist = options.getFunctionWhitelist();
    this.skipInvalid = options.shouldSkipInvalid();
    this.doNotSkipInvalidMacroForFunctions = options.getDoNotSkipInvalidMacroForFunctions();
    this.budget = budget;
  }

  /**
   * Substitutes the provided string with a given macro evaluator. Expands macros from right-to-left
   * recursively. If the string passed to parse is null, then null will be returned.
   *
   * @param str the raw string containing macro syntax
   * @return the original string with all macros expanded and substituted
   */
  @Nullable
  public String parse(@Nullable String str) throws InvalidMacroException {
    if (str == null) {
      return null;
    }
    // final string should have escapes that are not directly embedded in macro syntax replaced
    long maxAllowedLength = budget == null
        ? Long.MAX_VALUE : (long) str.length() + budget.maxExpandedGrowth;
    return replaceEscapedSyntax(parse(str, 0, maxAllowedLength, false).value);
  }

  /**
   * Recursive helper method for macro parsing. Expands macros from right-to-left up to a maximum
   * depth.
   *
   * @param str the raw string containing macro syntax
   * @param depth the current depth of expansion
   * @param maxAllowedLength maximum permitted length of any expanded string
   * @param insideEnclosingMacro whether this parse invocation is expanding a macro nested inside an
   *     enclosing {@code ${...}} expression
   * @return the parsed string and whether it contains a value from a sensitive macro function
   */
  private ParseResult parse(String str, int depth, long maxAllowedLength,
      boolean insideEnclosingMacro) throws InvalidMacroException {
    if (depth > MAX_SUBSTITUTION_DEPTH) {
      // Omit str because depth > 0 implies macro values have already been substituted into it.
      throw new InvalidMacroException(
          String.format("Failed substituting macro, expansion exceeded %d levels.",
              MAX_SUBSTITUTION_DEPTH));
    }

    // Spans of str that hold values substituted at this level, in current str coordinates.
    List<Span> spans = new ArrayList<>();
    boolean sensitive = false;
    MacroMetadata macroPosition = findRightmostMacro(str, str.length(), depth, spans,
        insideEnclosingMacro);
    while (macroPosition != null) {
      // in the case that the MacroEvaluator does not internally handle unspecified macros
      if (macroPosition.substitution == null) {
        if (depth > 0 || !spans.isEmpty()) {
          throw new InvalidMacroException("Unable to substitute macro.");
        }
        throw new InvalidMacroException(
            String.format("Unable to substitute macro in string %s.", str));
      }
      if (budget != null) {
        budget.consumeSubstitution();
        if (macroPosition.substitution.length() > maxAllowedLength) {
          throw new BudgetExceededException(
              "Macro substitution exceeded maximum allowed length of " + maxAllowedLength);
        }
      }
      String middle = macroPosition.substitution;
      boolean middleSensitive = macroPosition.sensitive;
      if (macroPosition.evaluateRecursively) {
        boolean nested = insideEnclosingMacro || hasEnclosingMacro(str, macroPosition.startIndex);
        ParseResult inner = parse(macroPosition.substitution, depth + 1, maxAllowedLength, nested);
        middle = inner.value;
        middleSensitive |= inner.sensitive;
      }
      if (budget != null) {
        long resultingLength = (long) macroPosition.startIndex + middle.length()
            + (str.length() - macroPosition.endIndex - 1);
        if (resultingLength > maxAllowedLength) {
          throw new BudgetExceededException(
              "Macro expansion exceeded maximum allowed length of " + maxAllowedLength);
        }
        budget.consumeCharsCopied(resultingLength);
      }
      String left = str.substring(0, macroPosition.startIndex);
      String right = str.substring(macroPosition.endIndex + 1);
      str = left + middle + right;
      updateSpans(spans, macroPosition, middle.length(), middleSensitive);
      sensitive |= middleSensitive;
      // if we need to evaluate recursively, we need to search from the end of the string
      // otherwise, we only need to start searching from where the previous macro began
      int startPos =
          macroPosition.evaluateRecursively ? str.length() : macroPosition.startIndex - 1;
      macroPosition = findRightmostMacro(str, startPos, depth, spans, insideEnclosingMacro);
    }
    return new ParseResult(str, sensitive);
  }

  /**
   * Find the rightmost macro in the specified string. If no macro is found, returns null. The
   * search will start at the specified position, then move left through the string. Macros to the
   * right of the specified position will be ignored.
   *
   * @param str the string to find a macro in
   * @param pos the position in the string to begin search for a macro.
   * @param depth the current depth of expansion
   * @param spans spans of {@code str} holding values substituted at this depth
   * @param insideEnclosingMacro whether {@code str} is already being expanded inside an outer macro
   * @return the rightmost macro and its position in the string
   * @throws InvalidMacroException if invalid macro syntax was found.
   */
  @Nullable
  private MacroMetadata findRightmostMacro(String str, int pos, int depth, List<Span> spans,
      boolean insideEnclosingMacro)
      throws InvalidMacroException {
    // find opening "${" skipping escaped syntax "\${" and allowing doubly-escaping "\\${".
    // Also skip "${" inside already-resolved opaque values (such as secrets or serialized maps)
    // so literal macro-like text in those values is never re-parsed when a left sibling resets pos.
    int startIndex = getStartIndex(str, pos);
    while (startIndex >= 0) {
      Span opaqueSpan = findOpaqueSpanContaining(spans, startIndex);
      if (opaqueSpan == null) {
        opaqueSpan = findOpaqueSpanContaining(spans, startIndex + 1);
      }
      if (opaqueSpan == null) {
        break;
      }
      int nextPos = Math.min(startIndex, opaqueSpan.start) - 1;
      startIndex = nextPos < 0 ? -1 : getStartIndex(str, nextPos);
    }
    if (startIndex < 0) {
      return null;
    }

    // found "${", now look for enclosing "}" and allow escaping "\}" and doubly-escaping "\\}"
    int endIndex = getFirstUnescapedTokenIndex('}', str, startIndex);
    if (endIndex < 0) {
      checkSubstitutedSpans(str, spans, startIndex, str.length() - 1);
      throw new InvalidMacroException("Could not find enclosing '}' for macro.");
    } else if (endIndex == startIndex + 2) {
      checkSubstitutedSpans(str, spans, startIndex, endIndex);
      throw new InvalidMacroException("Macro expression cannot be empty");
    }

    // macroStr = 'macroFunction(macroArguments)' or just 'property' for ${property}
    String macroStr = str.substring(startIndex + 2, endIndex).trim();

    // look for "(", which indicates there are arguments and allow escaping "\(" and doubly-escaping "\\("
    int argsStartIndex = getFirstUnescapedTokenIndex('(', macroStr, 0);

    // determine whether to use a macro function or a property lookup
    if (argsStartIndex >= 0) {
      return getMacroFunctionMetadata(startIndex, endIndex, macroStr, argsStartIndex, str,
          depth, spans, insideEnclosingMacro);
    } else {
      MacroMetadata alreadyExpanded = checkSubstitutedSpans(str, spans, startIndex, endIndex);
      if (alreadyExpanded != null) {
        return alreadyExpanded;
      }
      macroStr = replaceEscapedSyntax(macroStr);
      if (lookupsEnabled) {
        try {
          return MacroMetadata.substituted(macroEvaluator.lookup(macroStr), startIndex, endIndex,
              false);
        } catch (SensitiveMacroException e) {
          throw e;
        } catch (InvalidMacroException e) {
          if (!skipInvalid) {
            if (shouldSanitize(depth, spans, startIndex, endIndex)) {
              // Avoid reflecting resolved inner macro values in lookup errors.
              throw new InvalidMacroException("Failed to resolve macro argument.");
            }
            throw e;
          }
        }
      }

      // if we are not evaluating lookups and are not skipping invalid macros,
      // return the original string with the surrounding ${},
      // and turn off recursive evaluation to prevent it from getting evaluated in an infinite loop
      return MacroMetadata.literal(String.format("${%s}", macroStr), startIndex, endIndex);
    }
  }

  /**
   * Use macro function to evaluate the macro string.
   *
   * @param startIndex the start index of the macro string "$"
   * @param endIndex the end index of the macro string
   * @param macroStr the macro string to evaluate, without bracelet
   * @param argsStartIndex the index of start parenthesis
   * @param originalString the original string
   * @param depth the current depth of expansion
   * @param spans spans of {@code originalString} holding values substituted at this depth
   * @param insideEnclosingMacro whether this invocation is inside an outer macro
   */
  private MacroMetadata getMacroFunctionMetadata(int startIndex, int endIndex, String macroStr,
      int argsStartIndex,
      String originalString,
      int depth,
      List<Span> spans,
      boolean insideEnclosingMacro) {
    // check for closing ")" and allow escaping "\)" and doubly-escaping "\\)"
    int closingParenIndex = getFirstUnescapedTokenIndex(')', macroStr, 0);

    // this can only happen if we skip invalid or disable look up, the original string will contain unevaluated
    // macro, i.e {secure(${secure-key})}, in this case, the macroStr here will be "secure(${secure-key" and this
    // closing index will always be < 0.
    boolean containsUnevaluatedMacro = false;
    if ((!lookupsEnabled || skipInvalid) && closingParenIndex < 0) {
      // get ")" index using original string starting from end index
      int originalParenIndex = getFirstUnescapedTokenIndex(')', originalString, endIndex);
      // if found valid one, get the new macro string without "${" and set the correct closing ")" index
      if (originalParenIndex > endIndex) {
        // update end index to be next character after ")"
        endIndex = originalParenIndex + 1;
        // macro string should skip the first 2 characters "${"
        macroStr = originalString.substring(startIndex + 2, endIndex);
        closingParenIndex = getFirstUnescapedTokenIndex(')', macroStr, 0);
        containsUnevaluatedMacro = getStartIndex(macroStr, macroStr.length()) >= 0;
      } else if (originalParenIndex < 0) {
        checkSubstitutedSpans(originalString, spans, startIndex, originalString.length() - 1);
      }
    }

    // Checked after the ')' extension above so a stray '}' cannot stretch this macro over a
    // resolved secret.
    MacroMetadata alreadyExpanded = checkSubstitutedSpans(originalString, spans, startIndex,
        endIndex);
    if (alreadyExpanded != null) {
      return alreadyExpanded;
    }
    // if this macro string contains unevaluated macros, there is no point to continue calling the macro function
    if (containsUnevaluatedMacro) {
      return MacroMetadata.literal(String.format("${%s}", macroStr), startIndex, endIndex);
    }

    if (closingParenIndex < 0 || !macroStr.endsWith(")")) {
      throw new InvalidMacroException("Could not find enclosing ')' for macro arguments.");
    } else if (closingParenIndex != macroStr.length() - 1) {
      throw new InvalidMacroException("Macro arguments have extra invalid trailing ')'.");
    }

    // arguments and macroFunction are expected to have escapes replaced when being evaluated
    String arguments = replaceEscapedSyntax(
        macroStr.substring(argsStartIndex + 1, macroStr.length() - 1));
    String macroFunction = replaceEscapedSyntax(macroStr.substring(0, argsStartIndex));

    String[] args = Iterables.toArray(Splitter.on(ARGUMENT_DELIMITER).split(arguments),
        String.class);
    // if function evaluation is disabled, or this is not a whitelisted function, don't perform any evaluation.
    // if the whitelist is empty, that means no whitelist was set, so every function should be evaluated.
    if (functionsEnabled && (functionWhitelist.isEmpty() || functionWhitelist.contains(
        macroFunction))) {
      boolean isNested = insideEnclosingMacro || hasEnclosingMacro(originalString, startIndex);
      boolean sensitiveFunction = SENSITIVE_FUNCTIONS.contains(macroFunction);
      if (sensitiveFunction && isNested) {
        // Reject before invoking the evaluator so secrets cannot be reflected into skipped outer
        // macros, plugin validation errors, outbound requests, or secure-store invalid-ID logs.
        throw new SensitiveMacroException(
            String.format("Macro '%s' cannot be nested inside another macro.", macroFunction));
      }
      Map<String, String> mapProperties = null;
      try {
        switch (macroEvaluator.evaluateAs(macroFunction)) {
          case STRING:
            // Do not recursively parse resolved sensitive values so secrets containing literal
            // "${...}" syntax are neither mutated nor rejected.
            return MacroMetadata.substituted(macroEvaluator.evaluate(macroFunction, args),
                startIndex, endIndex, !sensitiveFunction, sensitiveFunction);
          case MAP:
            mapProperties = macroEvaluator.evaluateMap(macroFunction, args);
            break;
          default:
            // should not happen
            throw new IllegalStateException(
                "Unsupported macro object type, the supported types are string and map.");
        }
      } catch (SensitiveMacroException e) {
        throw e;
      } catch (InvalidMacroException e) {
        if (!skipInvalid || doNotSkipInvalidMacroForFunctions.contains(macroFunction)) {
          if (shouldSanitize(depth, spans, startIndex, endIndex)) {
            // Avoid reflecting resolved inner macro values in outer function errors.
            throw new InvalidMacroException("Failed to resolve nested macro.");
          }
          throw e;
        }
      }
      if (mapProperties != null) {
        if (sensitiveFunction && !"conn".equals(macroFunction)) {
          // Do not recursively parse values returned by external sensitive MAP functions (such as
          // oauth) so external providers cannot inject macros or break on literal "${".
          return MacroMetadata.substituted(GSON.toJson(mapProperties), startIndex, endIndex,
              false, true);
        }
        // Parse each map value outside the evaluator catch block (matching STRING recursion) so
        // fatal parse errors such as MAX_SUBSTITUTION_DEPTH are not swallowed by skipInvalid.
        Map<String, String> evaluated = new HashMap<>();
        boolean[] mapSensitive = {sensitiveFunction};
        mapProperties.forEach((key, val) -> {
          if (val == null) {
            evaluated.put(key, null);
            return;
          }
          long valMaxAllowedLength = budget == null
              ? Long.MAX_VALUE : (long) val.length() + budget.maxExpandedGrowth;
          ParseResult result = parse(val, depth + 1, valMaxAllowedLength, isNested);
          mapSensitive[0] |= result.sensitive;
          evaluated.put(key, replaceEscapedSyntax(result.value));
        });
        // Each map value was already parsed above; do not re-parse the serialized JSON so
        // crafted map keys cannot combine with resolved values into new macro expressions.
        return MacroMetadata.substituted(GSON.toJson(evaluated), startIndex, endIndex,
            false, mapSensitive[0]);
      }
    }
    // if we are not evaluating this function or are skipping invalid macros,
    // return the original string with the surrounding ${},
    // and turn off recursive evaluation to prevent it from getting evaluated in an infinite loop
    return MacroMetadata.literal(String.format("${%s}", macroStr), startIndex, endIndex);
  }

  @Nullable
  private static Span findOpaqueSpanContaining(List<Span> spans, int index) {
    for (Span span : spans) {
      if (span.opaque && span.start <= index && index < span.end) {
        return span;
      }
    }
    return null;
  }

  /**
   * Checks a macro at {@code [start, end]} against values substituted at this depth. A macro that
   * lies entirely inside one substituted value was already expanded by the recursive parse of that
   * value, so it is left unchanged. A macro that straddles a value from a sensitive function is
   * rejected, since evaluating or returning it would pass the secret along.
   *
   * @return a no-op metadata for an already expanded macro, or null to continue evaluation
   */
  @Nullable
  private static MacroMetadata checkSubstitutedSpans(String str, List<Span> spans, int start,
      int end) {
    for (Span span : spans) {
      if (span.start <= start && end < span.end) {
        return MacroMetadata.literal(str.substring(start, end + 1), start, end);
      }
    }
    for (Span span : spans) {
      if (span.sensitive && span.overlaps(start, end)) {
        throw new SensitiveMacroException(
            "Values of sensitive macros cannot be used inside another macro.");
      }
    }
    return null;
  }

  /**
   * Error messages are sanitized when they may contain substituted values, which is always the
   * case below the top level and otherwise only when the failing macro overlaps a value substituted
   * at this level. Sibling macros keep their original diagnostics.
   */
  private static boolean shouldSanitize(int depth, List<Span> spans, int start, int end) {
    if (depth > 0) {
      return true;
    }
    for (Span span : spans) {
      if (span.overlaps(start, end)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Updates substituted spans after the macro at {@code [startIndex, endIndex]} of the old string
   * was replaced with a value of {@code newLength} characters.
   */
  private static void updateSpans(List<Span> spans, MacroMetadata macro, int newLength,
      boolean sensitive) {
    int delta = newLength - (macro.endIndex - macro.startIndex + 1);
    if (!macro.substitutedValue && delta == 0) {
      // The macro text was put back unchanged.
      return;
    }
    boolean absorbedSensitive = false;
    boolean absorbedOpaque = false;
    boolean absorbed = false;
    Iterator<Span> iterator = spans.iterator();
    List<Span> shifted = new ArrayList<>();
    while (iterator.hasNext()) {
      Span span = iterator.next();
      if (span.end <= macro.startIndex) {
        continue;
      }
      iterator.remove();
      if (span.start > macro.endIndex) {
        shifted.add(new Span(span.start + delta, span.end + delta, span.sensitive, span.opaque));
      } else {
        absorbed = true;
        absorbedSensitive |= span.sensitive;
        absorbedOpaque |= span.opaque;
      }
    }
    spans.addAll(shifted);
    if (macro.substitutedValue || absorbed) {
      boolean spanSensitive = sensitive || absorbedSensitive;
      boolean opaque = spanSensitive || absorbedOpaque
          || (macro.substitutedValue && !macro.evaluateRecursively);
      spans.add(new Span(macro.startIndex, macro.startIndex + newLength,
          spanSensitive, opaque));
    }
  }

  /**
   * Returns true if {@code pos} lies inside an unclosed macro expression {@code ${...}} in
   * {@code str}. Plain braces {@code {...}} outside macros are tracked separately so JSON around a
   * top-level macro does not count as an enclosing macro. Inside a macro frame, plain '{' is
   * ignored and '(' / ')' toggle argument-list mode to match {@link #findRightmostMacro} so a
   * stray '}' inside an unclosed argument list does not close that macro.
   */
  private boolean hasEnclosingMacro(String str, int pos) {
    Deque<BraceFrame> frames = new ArrayDeque<>();
    int openMacros = 0;
    boolean escaped = false;
    for (int i = 0; i < pos; i++) {
      char c = str.charAt(i);
      if (escapingEnabled) {
        if (escaped) {
          escaped = false;
          continue;
        }
        if (c == '\\') {
          escaped = true;
          continue;
        }
      }
      BraceFrame top = frames.peek();
      boolean inMacro = top != null && top.macro;
      if (c == '$' && i + 1 < pos && str.charAt(i + 1) == '{') {
        frames.push(new BraceFrame(true));
        openMacros++;
        i++;
      } else if (c == '{' && !inMacro) {
        frames.push(new BraceFrame(false));
      } else if (c == '(' && inMacro) {
        top.inArgs = true;
      } else if (c == ')' && inMacro) {
        top.inArgs = false;
      } else if (c == '}' && top != null && !(inMacro && top.inArgs)) {
        frames.pop();
        if (inMacro) {
          openMacros--;
        }
      }
    }
    return openMacros > 0;
  }

  /**
   * Get the start index of a macro in the string, starting from the specified position and
   * searching left. In other words, the index of the rightmost '${' that is still left of the
   * specified position.
   *
   * @param str the string to search for the macro start syntax in
   * @param pos the position in the string to start the backwards search
   * @return the start index of the macro
   */
  private int getStartIndex(String str, int pos) {
    int startIndex = str.lastIndexOf("${", pos);
    while (isEscaped(startIndex, str)) {
      startIndex = startIndex < 3 ? -1 : str.lastIndexOf("${", startIndex - 3);
    }
    return startIndex;
  }

  private int getFirstUnescapedTokenIndex(char token, String str, int startIndex) {
    int index = str.indexOf(token, startIndex);
    while (isEscaped(index, str)) {
      index = str.indexOf(token, index + 1);
    }
    return index;
  }

  /**
   * Returns whether or not the character at a given index in a string is escaped. Escaped
   * characters have an odd number of preceding backslashes.
   *
   * @param index the index of the character to check for escaping
   * @param str the string in which the character is located at 'index'
   * @return if the character at the provided index is escaped
   */
  private boolean isEscaped(int index, String str) {
    if (!escapingEnabled) {
      return false;
    }
    int numPrecedingParens = 0;
    for (int i = index - 1; i >= 0; i--) {
      if (str.charAt(i) == '\\') {
        numPrecedingParens++;
      } else {
        break;
      }
    }
    // escaped tokens have an odd number of preceding backslashes
    return ((numPrecedingParens % 2) == 1);
  }

  /**
   * Strips all preceding backslash '\' characters.
   *
   * @param str the string to replace escaped syntax in
   * @return the string with no escaped syntax
   */
  private String replaceEscapedSyntax(String str) {
    if (!escapingEnabled) {
      return str;
    }
    StringBuilder syntaxRebuilder = new StringBuilder();
    boolean includeNextConsecutiveBackslash = false;
    for (int i = 0; i < str.length(); i++) {
      if (str.charAt(i) != '\\' || includeNextConsecutiveBackslash) {
        syntaxRebuilder.append(str.charAt(i));
        includeNextConsecutiveBackslash = false;
      } else {
        includeNextConsecutiveBackslash = true;
      }
    }
    return syntaxRebuilder.toString();
  }

  private static final class SensitiveMacroException extends InvalidMacroException {

    private SensitiveMacroException(String message) {
      super(message);
    }
  }

  static final class EvaluationBudget {

    private final int maxSubstitutions;
    private final int maxExpandedGrowth;
    private final long maxTotalCharsCopied;
    private int substitutions;
    private long totalCharsCopied;

    EvaluationBudget(int maxSubstitutions, int maxExpandedGrowth, long maxTotalCharsCopied) {
      this.maxSubstitutions = maxSubstitutions;
      this.maxExpandedGrowth = maxExpandedGrowth;
      this.maxTotalCharsCopied = maxTotalCharsCopied;
    }

    void consumeSubstitution() {
      if (++substitutions > maxSubstitutions) {
        throw new BudgetExceededException(
            "Macro evaluation exceeded maximum of " + maxSubstitutions + " substitutions");
      }
    }

    void consumeCharsCopied(long chars) {
      totalCharsCopied += chars;
      if (totalCharsCopied > maxTotalCharsCopied) {
        throw new BudgetExceededException(
            "Macro evaluation exceeded maximum of " + maxTotalCharsCopied + " copied characters");
      }
    }
  }

  static final class BudgetExceededException extends RuntimeException {

    BudgetExceededException(String message) {
      super(message);
    }
  }

  private static final class ParseResult {

    private final String value;
    private final boolean sensitive;

    private ParseResult(String value, boolean sensitive) {
      this.value = value;
      this.sensitive = sensitive;
    }
  }

  private static final class BraceFrame {

    private final boolean macro;
    private boolean inArgs;

    private BraceFrame(boolean macro) {
      this.macro = macro;
    }
  }

  /**
   * A half-open range {@code [start, end)} of a string that holds a substituted macro value.
   */
  private static final class Span {

    private final int start;
    private final int end;
    private final boolean sensitive;
    private final boolean opaque;

    private Span(int start, int end, boolean sensitive, boolean opaque) {
      this.start = start;
      this.end = end;
      this.sensitive = sensitive;
      this.opaque = opaque;
    }

    private boolean overlaps(int from, int to) {
      return start <= to && from < end;
    }
  }

  private static final class MacroMetadata {

    private final String substitution;
    private final int startIndex;
    private final int endIndex;
    private final boolean evaluateRecursively;
    private final boolean substitutedValue;
    private final boolean sensitive;

    private MacroMetadata(String substitution, int startIndex, int endIndex,
        boolean evaluateRecursively, boolean substitutedValue, boolean sensitive) {
      this.substitution = substitution;
      this.startIndex = startIndex;
      this.endIndex = endIndex;
      this.evaluateRecursively = evaluateRecursively;
      this.substitutedValue = substitutedValue;
      this.sensitive = sensitive;
    }

    private static MacroMetadata substituted(String value, int startIndex, int endIndex,
        boolean sensitive) {
      return substituted(value, startIndex, endIndex, true, sensitive);
    }

    private static MacroMetadata substituted(String value, int startIndex, int endIndex,
        boolean evaluateRecursively, boolean sensitive) {
      return new MacroMetadata(value, startIndex, endIndex, evaluateRecursively, true, sensitive);
    }

    private static MacroMetadata literal(String text, int startIndex, int endIndex) {
      return new MacroMetadata(text, startIndex, endIndex, false, false, false);
    }
  }

}
