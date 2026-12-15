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

package io.cdap.cdap.common.http;

import java.net.URI;
import javax.annotation.Nullable;

/**
 * Shared HTTP request-target validator and path canonicalizer used by both
 * {@link RequestGuardChannelHandler} and the edge Router {@code AuthenticationHandler}.
 *
 * <p>Enforces origin-form targets, rejects fragments ({@code '#'}), control/null bytes,
 * backslashes ({@code '\'} and {@code "%5c"}), malformed percent-encodings, illegal URI
 * characters, leading authority-form double slashes ({@code "//host"}), leading encoded slashes
 * ({@code "/%2F..."}), and dot-segments ({@code '.'}, {@code ".."}, {@code "%2e"},
 * {@code "%2F..%2F"}) while collapsing duplicate internal slashes ({@code "/a//b" -> "/a/b"}) for
 * compatibility with existing clients and preserving legitimate dotted identifiers (such as
 * {@code "a..b"}), Base64 app-state keys, and {@code "%2F"}-encoded connection names (such as
 * {@code "conn%2Fname"}).
 */
public final class HttpRequestTargetValidator {

  private final boolean rejectDoubleSlash;

  /**
   * Creates an {@link HttpRequestTargetValidator} that rejects leading {@code "//"} authority-form
   * targets while allowing duplicate internal path slashes to normalize via {@link URI#normalize()}
   * (matching {@code netty-http} routing semantics).
   */
  public HttpRequestTargetValidator() {
    this(false);
  }

  /**
   * Creates an {@link HttpRequestTargetValidator} with configurable double-slash rejection.
   *
   * @param rejectDoubleSlash whether {@code "//"} inside the path component is rejected
   */
  public HttpRequestTargetValidator(boolean rejectDoubleSlash) {
    this.rejectDoubleSlash = rejectDoubleSlash;
  }

  /**
   * Validates the wire request target against all origin-form and path-traversal hygiene rules.
   *
   * @param rawUri raw HTTP request target from the request line
   * @return machine-readable rejection reason tag, or {@code null} when valid
   */
  @Nullable
  public String validate(@Nullable String rawUri) {
    if (rawUri == null || rawUri.isEmpty()) {
      return "empty_target";
    }
    // Must be origin-form starting with '/', never authority-form '//host' or 'http://...'.
    if (rawUri.charAt(0) != '/' || (rawUri.length() >= 2 && rawUri.charAt(1) == '/')) {
      return "non_origin_target";
    }
    if (rawUri.indexOf('#') >= 0) {
      return "fragment_in_target";
    }

    int queryIdx = rawUri.indexOf('?');
    String path = queryIdx >= 0 ? rawUri.substring(0, queryIdx) : rawUri;

    // Validate entire URI for control bytes, illegal URI chars, and malformed percent escapes.
    for (int i = 0; i < rawUri.length(); i++) {
      char c = rawUri.charAt(i);
      if (c <= 0x1F || c == 0x7F) {
        return "control_char_in_target";
      }
      if (c == '\\' || c == '|' || c == ' ' || c == '<' || c == '>' || c == '"'
          || c == '{' || c == '}' || c == '^' || c == '`') {
        return "illegal_char_in_target";
      }
      if (c == '%') {
        int decodedByte = decodePercentEscape(rawUri, i);
        if (decodedByte < 0) {
          return "malformed_percent_encoding";
        }
        if (i < path.length() && (decodedByte <= 0x1F || decodedByte == 0x7F)) {
          return "encoded_control_byte";
        }
        if (i < path.length() && decodedByte == '\\') {
          return "encoded_backslash";
        }
        i += 2;
      }
    }

    if (rejectDoubleSlash && path.contains("//")) {
      return "double_slash_in_path";
    }
    if (path.length() >= 4 && path.charAt(1) == '%' && decodePercentEscape(path, 1) == '/') {
      return "encoded_leading_slash";
    }

    // Inspect each literal '/'-delimited segment AND any decoded '/'-delimited sub-segments for
    // dot-segments or empty segments (which would become '//' after URI.getPath() decoding).
    // Valid dotted IDs ('a..b') and encoded connection names ('conn%2Fname') remain permitted.
    int segStart = 1;
    while (segStart <= path.length()) {
      int nextSlash = path.indexOf('/', segStart);
      int segEnd = nextSlash < 0 ? path.length() : nextSlash;
      if (segEnd > segStart) {
        String segment = path.substring(segStart, segEnd);
        String decodedSegment = decodeSegmentSinglePass(segment);
        if (".".equals(decodedSegment) || "..".equals(decodedSegment)) {
          return "dot_segment_in_path";
        }
        if (decodedSegment.indexOf('/') >= 0) {
          String subRejection = validateDecodedSlashSubSegments(decodedSegment);
          if (subRejection != null) {
            return subRejection;
          }
        }
      }
      if (nextSlash < 0) {
        break;
      }
      segStart = nextSlash + 1;
    }

    // Ensure java.net.URI.create() used by netty-http and Router succeeds without scheme/authority.
    try {
      URI parsed = URI.create(rawUri);
      if (parsed.getScheme() != null || parsed.getAuthority() != null) {
        return "non_origin_target";
      }
      if (parsed.getFragment() != null) {
        return "fragment_in_target";
      }
    } catch (IllegalArgumentException e) {
      return "invalid_uri_syntax";
    }
    return null;
  }

  /**
   * Validates {@code rawUri} and returns its canonical decoded path component (without query
   * string), or {@code null} if {@code rawUri} fails validation.
   *
   * @param rawUri raw HTTP request target
   * @return canonical path or {@code null} when malformed/unsafe
   */
  @Nullable
  public String extractCanonicalPath(@Nullable String rawUri) {
    if (validate(rawUri) != null) {
      return null;
    }
    try {
      URI normalized = URI.create(rawUri).normalize();
      String path = normalized.getPath();
      if (path == null || !path.startsWith("/") || path.startsWith("//")) {
        return null;
      }
      if (rejectDoubleSlash && path.contains("//")) {
        return null;
      }
      return collapseDuplicateSlashes(path);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * Validates {@code rawUri} and returns its undecoded raw path component (query string stripped
   * and consecutive literal slashes collapsed, without percent-decoding {@code %2F} into
   * {@code '/'}), matching {@code netty-http} segment routing. Returns {@code null} if
   * {@code rawUri} fails validation.
   *
   * @param rawUri raw HTTP request target
   * @return validated undecoded path or {@code null} when malformed/unsafe
   */
  @Nullable
  public String extractRawPath(@Nullable String rawUri) {
    if (validate(rawUri) != null) {
      return null;
    }
    int queryIdx = rawUri.indexOf('?');
    String path = queryIdx >= 0 ? rawUri.substring(0, queryIdx) : rawUri;
    if (!path.startsWith("/") || path.startsWith("//")) {
      return null;
    }
    if (rejectDoubleSlash && path.contains("//")) {
      return null;
    }
    return collapseDuplicateSlashes(path);
  }

  /**
   * Collapses consecutive {@code '/'} characters inside a validated origin-form path so downstream
   * bypass and containment checks observe the exact same single-slash path as {@code netty-http}.
   */
  String collapseDuplicateSlashes(String path) {
    if (path.indexOf("//") < 0) {
      return path;
    }
    StringBuilder collapsed = new StringBuilder(path.length());
    boolean prevSlash = false;
    for (int i = 0; i < path.length(); i++) {
      char c = path.charAt(i);
      if (c == '/') {
        if (!prevSlash) {
          collapsed.append(c);
          prevSlash = true;
        }
      } else {
        collapsed.append(c);
        prevSlash = false;
      }
    }
    return collapsed.toString();
  }

  /**
   * Validates sub-segments produced by percent-encoded {@code %2F} slashes inside a single literal
   * path segment so encoded traversal ({@code foo%2F..%2Fvictim}) and encoded double slashes
   * ({@code %2Ffoo}, {@code foo%2F}, {@code foo%2F%2Fbar}) are rejected while legal encoded names
   * ({@code conn%2Fname}) pass.
   */
  @Nullable
  private String validateDecodedSlashSubSegments(String decodedSegment) {
    int subStart = 0;
    while (true) {
      int slashIdx = decodedSegment.indexOf('/', subStart);
      int subEnd = slashIdx < 0 ? decodedSegment.length() : slashIdx;
      String sub = decodedSegment.substring(subStart, subEnd);
      if (sub.isEmpty()) {
        return "encoded_double_slash";
      }
      if (".".equals(sub) || "..".equals(sub)) {
        return "dot_segment_in_path";
      }
      if (slashIdx < 0) {
        break;
      }
      subStart = slashIdx + 1;
    }
    return null;
  }

  /**
   * Decodes a {@code %XX} escape starting at {@code percentIndex}, returning {@code 0..255} or
   * {@code -1} if truncated or non-hex.
   */
  private int decodePercentEscape(String input, int percentIndex) {
    if (percentIndex + 2 >= input.length()) {
      return -1;
    }
    int hi = hexValue(input.charAt(percentIndex + 1));
    int lo = hexValue(input.charAt(percentIndex + 2));
    if (hi < 0 || lo < 0) {
      return -1;
    }
    return (hi << 4) | lo;
  }

  /**
   * Performs a single percent-decoding pass on a path segment for dot-segment and encoded-slash
   * inspection.
   */
  private String decodeSegmentSinglePass(String segment) {
    if (segment.indexOf('%') < 0) {
      return segment;
    }
    StringBuilder sb = new StringBuilder(segment.length());
    for (int i = 0; i < segment.length(); i++) {
      char c = segment.charAt(i);
      if (c == '%') {
        int decoded = decodePercentEscape(segment, i);
        if (decoded >= 0) {
          sb.append((char) decoded);
          i += 2;
          continue;
        }
      }
      sb.append(c);
    }
    return sb.toString();
  }

  /**
   * Parses a single ASCII hex digit into its numeric value {@code 0..15}, or {@code -1}.
   */
  private int hexValue(char c) {
    if (c >= '0' && c <= '9') {
      return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
      return 10 + (c - 'a');
    }
    if (c >= 'A' && c <= 'F') {
      return 10 + (c - 'A');
    }
    return -1;
  }
}
