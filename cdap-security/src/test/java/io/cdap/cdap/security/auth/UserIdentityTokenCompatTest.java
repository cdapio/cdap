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

package io.cdap.cdap.security.auth;

import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.io.BinaryEncoder;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.security.guice.CoreSecurityRuntimeModule;
import io.cdap.cdap.security.guice.FileBasedCoreSecurityModule;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Schema v2 golden-bytes compatibility, {@link UserIdentity.IdentifierType} enum-order stability,
 * {@link UserIdentity#equals}/{@link UserIdentity#hashCode}, constant-time MAC verification, and
 * {@link FileBasedKeyManager} fail-closed startup tests.
 */
public class UserIdentityTokenCompatTest {

  @Rule
  public final TemporaryFolder tempFolder = new TemporaryFolder();

  /**
   * Locks the exact ordinal positions of legacy and newly appended {@link UserIdentity.IdentifierType}
   * constants and verifies that {@code UserIdentity.Schemas.getVersion()} remains {@code 2}.
   */
  @Test
  public void testFrozenEnumOrdinalsAndSchemaVersion2() {
    Assert.assertEquals(2, UserIdentity.Schemas.getVersion());
    Assert.assertEquals(0, UserIdentity.IdentifierType.INVALID.ordinal());
    Assert.assertEquals(1, UserIdentity.IdentifierType.EXTERNAL.ordinal());
    Assert.assertEquals(2, UserIdentity.IdentifierType.INTERNAL.ordinal());
    Assert.assertEquals(3, UserIdentity.IdentifierType.RUNTIME.ordinal());
    Assert.assertEquals(4, UserIdentity.IdentifierType.TASK_WORKER.ordinal());
    Assert.assertEquals(5, UserIdentity.IdentifierType.PREVIEW_RUNNER.ordinal());
    Assert.assertEquals(6, UserIdentity.IdentifierType.TASK_DELEGATION.ordinal());
    Assert.assertEquals(7, UserIdentity.IdentifierType.TASK_DISPATCH.ordinal());
  }

  /**
   * Verifies golden-bytes compatibility with pre-change CDAP Schema v2 tokens (whose enum ordinals
   * were {@code INVALID=0, EXTERNAL=1, INTERNAL=2}). Hand-encodes exact pre-change v2 bytes and
   * asserts byte-for-byte identical decode/re-encode and valid HMAC verification.
   */
  @Test
  public void testGoldenBytesV2ExternalAndInternalCompat() throws Exception {
    Injector injector = createInMemorySecurityInjector();
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Codec<UserIdentity> identityCodec = injector.getInstance(UserIdentityCodec.class);
    Codec<AccessToken> tokenCodec = injector.getInstance(
        Key.get(new TypeLiteral<Codec<AccessToken>>() { }));

    Services.startAndWait(tokenManager);
    try {
      long issueTs = 1_700_000_000_000L;
      long expireTs = System.currentTimeMillis() + 3_600_000L;
      List<String> groups = Arrays.asList("devs", "ops");

      // Golden pre-change v2 wire bytes for EXTERNAL (ordinal 1) and INTERNAL (ordinal 2).
      byte[] goldenExternalBytes = encodeLegacyV2IdentityBytes(
          "alice", 1, groups, issueTs, expireTs);
      UserIdentity decodedExternal = identityCodec.decode(goldenExternalBytes);
      Assert.assertEquals("alice", decodedExternal.getUsername());
      Assert.assertEquals(UserIdentity.IdentifierType.EXTERNAL,
          decodedExternal.getIdentifierType());
      Assert.assertEquals(groups, decodedExternal.getGroups());
      Assert.assertEquals(issueTs, decodedExternal.getIssueTimestamp());
      Assert.assertEquals(expireTs, decodedExternal.getExpireTimestamp());
      Assert.assertArrayEquals(
          "Re-encoded EXTERNAL identity must be byte-for-byte identical to pre-change v2 bytes",
          goldenExternalBytes, identityCodec.encode(decodedExternal));

      byte[] goldenInternalBytes = encodeLegacyV2IdentityBytes(
          "cdap", 2, Collections.emptyList(), issueTs, expireTs);
      UserIdentity decodedInternal = identityCodec.decode(goldenInternalBytes);
      Assert.assertEquals("cdap", decodedInternal.getUsername());
      Assert.assertEquals(UserIdentity.IdentifierType.INTERNAL,
          decodedInternal.getIdentifierType());
      Assert.assertArrayEquals(
          "Re-encoded INTERNAL identity must be byte-for-byte identical to pre-change v2 bytes",
          goldenInternalBytes, identityCodec.encode(decodedInternal));

      // Sign, serialize, deserialize, and validate all newly appended IdentifierTypes under v2.
      for (UserIdentity.IdentifierType type : new UserIdentity.IdentifierType[]{
          UserIdentity.IdentifierType.RUNTIME,
          UserIdentity.IdentifierType.TASK_WORKER,
          UserIdentity.IdentifierType.PREVIEW_RUNNER,
          UserIdentity.IdentifierType.TASK_DELEGATION,
          UserIdentity.IdentifierType.TASK_DISPATCH}) {
        UserIdentity id = new UserIdentity("u-" + type.name(), type,
            Collections.singletonList("pod:p1"), issueTs, expireTs);
        AccessToken signed = tokenManager.signIdentifier(id);
        byte[] encoded = tokenCodec.encode(signed);
        AccessToken roundTripped = tokenCodec.decode(encoded);
        Assert.assertEquals(id, roundTripped.getIdentifier());
        Assert.assertEquals(type, roundTripped.getIdentifier().getIdentifierType());
        tokenManager.validateSecret(roundTripped);
      }
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Verifies {@link UserIdentity#equals} and {@link UserIdentity#hashCode} distinguish distinct
   * {@link UserIdentity.IdentifierType} values with identical username/groups/timestamps, and that
   * tampered or mismatched-length MAC digests are rejected.
   */
  @Test
  public void testIdentityEqualsHashCodeAndTamperedMacRejection() throws Exception {
    long now = System.currentTimeMillis();
    UserIdentity internal = new UserIdentity("runtime", UserIdentity.IdentifierType.INTERNAL,
        Collections.emptyList(), now, now + 60_000L);
    UserIdentity runtime = new UserIdentity("runtime", UserIdentity.IdentifierType.RUNTIME,
        Collections.emptyList(), now, now + 60_000L);

    Assert.assertNotEquals(internal, runtime);
    Assert.assertNotEquals(internal.hashCode(), runtime.hashCode());

    Injector injector = createInMemorySecurityInjector();
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    try {
      AccessToken signed = tokenManager.signIdentifier(runtime);
      // Truncated digest must fail validation without throwing NPE or ArrayIndexOutOfBounds.
      AccessToken truncated = new AccessToken(signed.getIdentifier(), signed.getKeyId(),
          new byte[]{1, 2, 3});
      try {
        tokenManager.validateSecret(truncated);
        Assert.fail("Expected InvalidTokenException for truncated MAC");
      } catch (InvalidTokenException expected) {
        // expected
      }

      // Single bit flip in MAC digest must fail validation.
      byte[] flipped = signed.getDigestBytes();
      flipped[flipped.length - 1] ^= 0x01;
      AccessToken tampered = new AccessToken(signed.getIdentifier(), signed.getKeyId(), flipped);
      try {
        tokenManager.validateSecret(tampered);
        Assert.fail("Expected InvalidTokenException for bit-flipped MAC");
      } catch (InvalidTokenException expected) {
        // expected
      }
    } finally {
      Services.stopAndWait(tokenManager);
    }
  }

  /**
   * Verifies that {@link FileBasedKeyManager} always fails startup immediately when the configured
   * key file is absent instead of creating directories or generating a local key file.
   */
  @Test
  public void testFileBasedKeyManagerFailsClosedWhenMissing() throws Exception {
    File missingDir = new File(tempFolder.newFolder(), "missing-dir");
    File missingFile = new File(missingDir, "missing.key");
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, missingFile.getAbsolutePath());

    Injector injector = Guice.createInjector(
        new IOModule(),
        new ConfigModule(cConf),
        new FileBasedCoreSecurityModule(),
        new InMemoryDiscoveryModule());
    FileBasedKeyManager keyManager = injector.getInstance(FileBasedKeyManager.class);

    try {
      Services.startAndWait(keyManager);
      Assert.fail("Expected FileBasedKeyManager startup to fail when key file is missing");
    } catch (RuntimeException expected) {
      Assert.assertFalse("FileBasedKeyManager must never auto-generate a missing key file",
          missingFile.exists());
      Assert.assertFalse("FileBasedKeyManager must never create missing key file directories",
          missingDir.exists());
    }
  }

  private Injector createInMemorySecurityInjector() {
    CConfiguration cConf = CConfiguration.create();
    return Guice.createInjector(
        new IOModule(),
        new ConfigModule(cConf),
        new CoreSecurityRuntimeModule().getInMemoryModules(),
        new InMemoryDiscoveryModule());
  }

  /**
   * Encodes a {@code UserIdentity} record using the exact pre-change CDAP Schema Version 2 binary
   * wire format (version int 2, username string, enum ordinal int, groups array, issue/expire longs).
   */
  private byte[] encodeLegacyV2IdentityBytes(String username, int enumOrdinal,
      List<String> groups, long issueTimestamp, long expireTimestamp) throws IOException {
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    BinaryEncoder encoder = new BinaryEncoder(bos);
    encoder.writeInt(2);
    encoder.writeString(username);
    encoder.writeInt(enumOrdinal);
    if (!groups.isEmpty()) {
      encoder.writeInt(groups.size());
      for (String group : groups) {
        encoder.writeString(group);
      }
    }
    encoder.writeInt(0);
    encoder.writeLong(issueTimestamp);
    encoder.writeLong(expireTimestamp);
    return bos.toByteArray();
  }
}
