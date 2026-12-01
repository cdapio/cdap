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

package io.cdap.cdap.etl.common;

import io.cdap.cdap.api.macro.InvalidMacroException;
import io.cdap.cdap.api.security.store.SecureStore;
import io.cdap.cdap.api.security.store.SecureStoreData;
import io.cdap.cdap.api.security.store.SecureStoreMetadata;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link SecureStoreMacroEvaluator}.
 */
public class SecureStoreMacroEvaluatorTest {

  private static final String NAMESPACE = "default";

  @Test
  public void testEvaluateResolvesStoredSecret() {
    SecureStore store = new InMemorySecureStore(Collections.singletonMap("db_pass", "s3cr3t-value"));
    SecureStoreMacroEvaluator evaluator = new SecureStoreMacroEvaluator(NAMESPACE, store);
    Assert.assertEquals("s3cr3t-value", evaluator.evaluate(SecureStoreMacroEvaluator.FUNCTION_NAME, "db_pass"));
  }

  @Test
  public void testLookupErrorOmitsPropertyNameAndCause() {
    SecureStore store = new InMemorySecureStore(Collections.emptyMap());
    SecureStoreMacroEvaluator evaluator = new SecureStoreMacroEvaluator(NAMESPACE, store);
    String secretArg = "SENSITIVE_CANARY_VALUE";
    try {
      evaluator.lookup(secretArg);
      Assert.fail("Expected InvalidMacroException from lookup");
    } catch (InvalidMacroException e) {
      Assert.assertEquals("Failed to resolve macro argument.", e.getMessage());
      Assert.assertFalse(e.getMessage().contains(secretArg));
      Assert.assertNull(e.getCause());
    }
  }

  @Test
  public void testEvaluateErrorOmitsArgumentAndCause() {
    SecureStore store = new InMemorySecureStore(Collections.emptyMap());
    SecureStoreMacroEvaluator evaluator = new SecureStoreMacroEvaluator(NAMESPACE, store);
    String secretArg = "SENSITIVE_KEY_CANARY";
    try {
      evaluator.evaluate(SecureStoreMacroEvaluator.FUNCTION_NAME, secretArg);
      Assert.fail("Expected InvalidMacroException for missing secure key");
    } catch (InvalidMacroException e) {
      Assert.assertEquals("Failed to resolve macro 'secure'.", e.getMessage());
      Assert.assertFalse(e.getMessage().contains(secretArg));
      Assert.assertFalse(e.getMessage().contains("not found"));
      Assert.assertNull(e.getCause());
    }
  }

  @Test
  public void testEvaluateValidatesFunctionNameAndArity() {
    SecureStore store = new InMemorySecureStore(Collections.emptyMap());
    SecureStoreMacroEvaluator evaluator = new SecureStoreMacroEvaluator(NAMESPACE, store);
    try {
      evaluator.evaluate("other", "key");
      Assert.fail("Expected IllegalArgumentException for wrong function name");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().contains("Invalid function name"));
    }

    try {
      evaluator.evaluate(SecureStoreMacroEvaluator.FUNCTION_NAME, "k1", "k2");
      Assert.fail("Expected InvalidMacroException for wrong argument count");
    } catch (InvalidMacroException expected) {
      Assert.assertTrue(expected.getMessage().contains("exactly 1 argument"));
    }
  }

  private static final class InMemorySecureStore implements SecureStore {

    private final Map<String, String> data;

    private InMemorySecureStore(Map<String, String> data) {
      this.data = data;
    }

    @Override
    public List<SecureStoreMetadata> list(String namespace) {
      return Collections.emptyList();
    }

    @Override
    public SecureStoreData get(String namespace, String name) throws Exception {
      byte[] bytes = getData(namespace, name);
      return new SecureStoreData(new SecureStoreMetadata(name, "", 0L, Collections.emptyMap()), bytes);
    }

    @Override
    public byte[] getData(String namespace, String name) throws Exception {
      String value = data.get(name);
      if (value == null) {
        throw new IOException("Secure key '" + name + "' not found in namespace '" + namespace + "'");
      }
      return value.getBytes(StandardCharsets.UTF_8);
    }
  }
}
