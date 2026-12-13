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

package io.cdap.cdap.security.auth.verifier;

import com.google.inject.AbstractModule;
import com.google.inject.Inject;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.impersonation.SecurityUtil;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Idempotent Guice module binding {@link VerifiedPrincipalResolver} explicitly inside
 * {@link #configure()} via {@link VerifiedPrincipalResolverProvider}.
 *
 * <p>Implements class-based {@link #equals(Object)} and {@link #hashCode()} so top-level modules
 * (such as {@code HttpServerSecurityModule} and {@code AuthorizationEnforcementModule}) can each
 * install it safely without binding collisions.
 */
public final class VerifiedPrincipalResolverModule extends AbstractModule {

  @Override
  protected void configure() {
    bind(VerifiedPrincipalResolver.class)
        .toProvider(VerifiedPrincipalResolverProvider.class)
        .in(Scopes.SINGLETON);
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof VerifiedPrincipalResolverModule;
  }

  @Override
  public int hashCode() {
    return VerifiedPrincipalResolverModule.class.hashCode();
  }

  /**
   * Explicit {@link Provider} constructing {@link DefaultVerifiedPrincipalResolver} from optional
   * security bindings. Fails fast if internal authentication is enabled and {@link TokenManager}
   * or {@code Codec<AccessToken>} is absent.
   */
  private static final class VerifiedPrincipalResolverProvider
      implements Provider<VerifiedPrincipalResolver> {

    private final CConfiguration cConf;
    @Nullable
    private TokenManager tokenManager;
    @Nullable
    private Codec<AccessToken> accessTokenCodec;
    @Nullable
    private CredentialCipherService cipherService;
    @Nullable
    private TokenClaimsCodec claimsCodec;

    @Inject
    VerifiedPrincipalResolverProvider(CConfiguration cConf) {
      this.cConf = Objects.requireNonNull(cConf, "cConf");
    }

    @Inject(optional = true)
    void setTokenManager(@Nullable TokenManager tokenManager) {
      this.tokenManager = tokenManager;
    }

    @Inject(optional = true)
    void setAccessTokenCodec(@Nullable Codec<AccessToken> accessTokenCodec) {
      this.accessTokenCodec = accessTokenCodec;
    }

    @Inject(optional = true)
    void setCipherService(@Nullable CredentialCipherService cipherService) {
      this.cipherService = cipherService;
    }

    @Inject(optional = true)
    void setClaimsCodec(@Nullable TokenClaimsCodec claimsCodec) {
      this.claimsCodec = claimsCodec;
    }

    @Override
    public VerifiedPrincipalResolver get() {
      boolean internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
      if (internalAuthEnabled && (tokenManager == null || accessTokenCodec == null)) {
        throw new IllegalStateException(
            "TokenManager and Codec<AccessToken> bindings are required for "
                + "VerifiedPrincipalResolver when internal auth is enabled");
      }
      if (cipherService == null && isUserCredentialEncryptionConfigured(cConf)) {
        throw new IllegalStateException(
            "CredentialCipherService binding is required for VerifiedPrincipalResolver when user "
                + "credential encryption is configured");
      }
      CredentialCipherService effectiveCipher = cipherService != null
          ? cipherService
          : new DisabledCredentialCipherService();
      TokenClaimsCodec effectiveClaimsCodec = claimsCodec != null
          ? claimsCodec
          : new TokenClaimsCodec();
      return new DefaultVerifiedPrincipalResolver(
          cConf, tokenManager, accessTokenCodec, effectiveCipher, effectiveClaimsCodec);
    }

    /**
     * Returns {@code true} if {@code cConf} configures a non-{@code NONE} user credential AEAD
     * cipher name.
     */
    private boolean isUserCredentialEncryptionConfigured(CConfiguration conf) {
      String cipherName =
          conf.getTrimmed(Constants.Security.Encryption.USER_CREDENTIAL_ENCRYPTION_CIPHER_NAME);
      return cipherName != null && !cipherName.isEmpty() && !"NONE".equalsIgnoreCase(cipherName);
    }
  }
}
