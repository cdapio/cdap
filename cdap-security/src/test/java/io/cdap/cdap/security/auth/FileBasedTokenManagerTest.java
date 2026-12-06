/*
 * Copyright © 2014-2018 Cask Data, Inc.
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

import com.google.common.collect.Lists;
import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.guice.ConfigModule;
import io.cdap.cdap.common.guice.IOModule;
import io.cdap.cdap.common.guice.InMemoryDiscoveryModule;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.service.Services;
import io.cdap.cdap.common.utils.ImmutablePair;
import io.cdap.cdap.common.utils.Tasks;
import io.cdap.cdap.security.guice.FileBasedCoreSecurityModule;
import io.cdap.cdap.security.tools.AuthenticationTool;
import java.io.File;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Tests for a key manager that saves keys to file.
 */
public class FileBasedTokenManagerTest extends TestTokenManager {

  @ClassRule
  public static final TemporaryFolder TEMP_FOLDER = new TemporaryFolder();

  @Override
  protected ImmutablePair<TokenManager, Codec<AccessToken>> getTokenManagerAndCodec()
      throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    Path keyFile = Paths.get(cConf.get(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH));
    new AuthenticationTool().generateKeyFile(cConf, keyFile);
    Injector injector = Guice.createInjector(new IOModule(),
                                             new ConfigModule(cConf),
                                             new FileBasedCoreSecurityModule(),
                                             new InMemoryDiscoveryModule());
    TokenManager tokenManager = injector.getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);
    Codec<AccessToken> tokenCodec = injector.getInstance(AccessTokenCodec.class);
    return new ImmutablePair<>(tokenManager, tokenCodec);
  }

  /**
   * Test that two token managers can share a key that is written to a file.
   */
  @Test
  public void testFileBasedKey() throws Exception {
    // Create two token managers that points to the same path
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, TEMP_FOLDER.newFolder().getAbsolutePath());
    Path keyFile = Paths.get(cConf.get(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH));
    new AuthenticationTool().generateKeyFile(cConf, keyFile);

    TokenManager tokenManager = Guice.createInjector(
      new IOModule(),
      new ConfigModule(cConf),
      new FileBasedCoreSecurityModule(),
      new InMemoryDiscoveryModule()).getInstance(TokenManager.class);
    Services.startAndWait(tokenManager);

    TokenManager tokenManager2 = Guice.createInjector(
      new IOModule(),
      new ConfigModule(cConf),
      new FileBasedCoreSecurityModule(),
      new InMemoryDiscoveryModule()).getInstance(TokenManager.class);
    Services.startAndWait(tokenManager2);

    Assert.assertNotSame("ERROR: Both token managers refer to the same object.", tokenManager, tokenManager2);

    String user = "testuser";
    long now = System.currentTimeMillis();
    List<String> groups = Lists.newArrayList("users", "admins");
    UserIdentity identifier = new UserIdentity(user, UserIdentity.IdentifierType.EXTERNAL, groups, now,
                                               now + TOKEN_DURATION);

    AccessToken token = tokenManager.signIdentifier(identifier);

    // Since both tokenManagers have the same key, they must both be able to validate the secret.
    tokenManager.validateSecret(token);
    tokenManager2.validateSecret(token);
  }

  @Test
  public void testKeyUpdate() throws Exception {
    File keyDir = TEMP_FOLDER.newFolder();
    File keyFile = new File(keyDir, "key");

    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, keyFile.getAbsolutePath());

    Injector injector = Guice.createInjector(
      new IOModule(),
      new ConfigModule(cConf),
      new FileBasedCoreSecurityModule(),
      new InMemoryDiscoveryModule()
    );

    Codec<KeyIdentifier> codec = injector.getInstance(Key.get(new TypeLiteral<Codec<KeyIdentifier>>() { }));
    FileBasedKeyManager keyManager = injector.getInstance(FileBasedKeyManager.class);

    KeyIdentifier keyIdentifier = generateAndSaveKey(keyFile.toPath(), keyManager, codec, 0);

    // Set the last modified time to 10 seconds ago to workaround the MacOS FS timestamp granularity (1 second)
    // so that test can run faster.
    // noinspection ResultOfMethodCallIgnored
    keyFile.setLastModified(System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(10));

    try {
      Services.startAndWait(keyManager);
      // Upon the key manager starts, the current key should be the same as the one from the key file.
      Assert.assertEquals(keyIdentifier, keyManager.currentKey);

      // Now update the key by doing an atomic move
      Path tempFile = TEMP_FOLDER.newFile().toPath();
      keyIdentifier = generateAndSaveKey(tempFile, keyManager, codec, 1);
      Files.move(tempFile, keyFile.toPath(), StandardCopyOption.ATOMIC_MOVE);

      // Wait for the key change in the key manager
      Tasks.waitFor(keyIdentifier, () -> keyManager.currentKey, 20, TimeUnit.SECONDS, 100, TimeUnit.MILLISECONDS);

    } finally {
      Services.stopAndWait(keyManager);
    }
  }

  @Test
  public void testAuthenticationToolGeneratesKeyWithoutOverwriting() throws Exception {
    Path keyFile = TEMP_FOLDER.newFolder().toPath().resolve("nested").resolve("keyfile");
    AuthenticationTool.main(new String[]{"-g", keyFile.toString()});
    Assert.assertTrue(Files.exists(keyFile));
    if (keyFile.getFileSystem().supportedFileAttributeViews().contains("posix")) {
      Assert.assertEquals("rw-------",
          PosixFilePermissions.toString(Files.getPosixFilePermissions(keyFile)));
    }
    byte[] firstKeyBytes = Files.readAllBytes(keyFile);

    // Re-running -g on an existing path must not overwrite the existing key file.
    AuthenticationTool.main(new String[]{"-g", keyFile.toString()});
    Assert.assertArrayEquals(firstKeyBytes, Files.readAllBytes(keyFile));

    // Direct API invocation throws FileAlreadyExistsException when key file already exists.
    AuthenticationTool tool = new AuthenticationTool();
    CConfiguration cConf = CConfiguration.create();
    try {
      tool.generateKeyFile(cConf, keyFile);
      Assert.fail("Expected FileAlreadyExistsException when key file already exists");
    } catch (FileAlreadyExistsException expected) {
      // expected
    }
  }

  @Test
  public void testKeyUpdateRetriesAfterCorruptFileAndHandlesMissingFile() throws Exception {
    File keyDir = TEMP_FOLDER.newFolder();
    File keyFile = new File(keyDir, "key");

    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.Security.CFG_FILE_BASED_KEYFILE_PATH, keyFile.getAbsolutePath());

    Injector injector = Guice.createInjector(
        new IOModule(),
        new ConfigModule(cConf),
        new FileBasedCoreSecurityModule(),
        new InMemoryDiscoveryModule());

    Codec<KeyIdentifier> delegateCodec = injector.getInstance(
        Key.get(new TypeLiteral<Codec<KeyIdentifier>>() { }));
    CountDownLatch failedDecodeLatch = new CountDownLatch(1);
    Codec<KeyIdentifier> observingCodec = new Codec<KeyIdentifier>() {
      @Override
      public byte[] encode(KeyIdentifier object) throws IOException {
        return delegateCodec.encode(object);
      }

      @Override
      public KeyIdentifier decode(byte[] data) throws IOException {
        try {
          return delegateCodec.decode(data);
        } catch (IOException e) {
          failedDecodeLatch.countDown();
          throw e;
        }
      }
    };
    FileBasedKeyManager keyManager = new FileBasedKeyManager(cConf, observingCodec);

    KeyIdentifier initialKey = generateAndSaveKey(keyFile.toPath(), keyManager, delegateCodec, 0);
    // noinspection ResultOfMethodCallIgnored
    keyFile.setLastModified(System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(20));

    try {
      Services.startAndWait(keyManager);
      Assert.assertEquals(initialKey, keyManager.currentKey);

      // Write corrupt bytes with a newer mtime and wait for the watcher to fail decoding it
      long corruptMtime = System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(10);
      Files.write(keyFile.toPath(), new byte[]{0, 1, 2});
      // noinspection ResultOfMethodCallIgnored
      keyFile.setLastModified(corruptMtime);
      Assert.assertTrue("Expected key watcher to attempt decode of corrupt file",
          failedDecodeLatch.await(15, TimeUnit.SECONDS));
      Assert.assertEquals(initialKey, keyManager.currentKey);

      // Replace with a valid key carrying the SAME mtime as the failed corrupt attempt to prove
      // lastModified was not updated before decode succeeded
      KeyIdentifier rotatedKey = keyManager.generateKey(keyManager.createKeyGenerator(), 1);
      Path tempFile = TEMP_FOLDER.newFile().toPath();
      Files.write(tempFile, delegateCodec.encode(rotatedKey));
      Files.move(tempFile, keyFile.toPath(), StandardCopyOption.ATOMIC_MOVE);
      // noinspection ResultOfMethodCallIgnored
      keyFile.setLastModified(corruptMtime);

      Tasks.waitFor(rotatedKey, () -> keyManager.currentKey, 20, TimeUnit.SECONDS, 100,
          TimeUnit.MILLISECONDS);
    } finally {
      Services.stopAndWait(keyManager);
    }
  }

  private KeyIdentifier generateAndSaveKey(Path keyFile, FileBasedKeyManager keyManager,
                                           Codec<KeyIdentifier> codec,
                                           int keyId) throws NoSuchAlgorithmException, IOException {
    KeyIdentifier keyIdentifier = keyManager.generateKey(keyManager.createKeyGenerator(), keyId);
    Files.write(keyFile, codec.encode(keyIdentifier));
    return keyIdentifier;
  }
}
