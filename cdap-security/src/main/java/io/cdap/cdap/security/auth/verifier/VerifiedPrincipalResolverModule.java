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
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import com.google.inject.TypeLiteral;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.encryption.CredentialCipherService;
import io.cdap.cdap.common.encryption.DisabledCredentialCipherService;
import io.cdap.cdap.common.io.Codec;
import io.cdap.cdap.common.security.auth.TokenClaimsCodec;
import io.cdap.cdap.security.auth.AccessToken;
import io.cdap.cdap.security.auth.TokenManager;
import io.cdap.cdap.security.impersonation.SecurityUtil;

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
   * Explicit {@link Provider} constructing {@link DefaultVerifiedPrincipalResolver}. Fails fast if
   * internal auth is enabled and {@link TokenManager} or {@code Codec<AccessToken>} is absent.
   */
  private static final class VerifiedPrincipalResolverProvider
      implements Provider<VerifiedPrincipalResolver> {

    private static final Key<Codec<AccessToken>> ACCESS_TOKEN_CODEC_KEY =
        Key.get(new TypeLiteral<Codec<AccessToken>>() {
        });

    private final CConfiguration cConf;
    private final Injector injector;

    @Inject
    VerifiedPrincipalResolverProvider(CConfiguration cConf, Injector injector) {
      this.cConf = cConf;
      this.injector = injector;
    }

    @Override
    public VerifiedPrincipalResolver get() {
      boolean internalAuthEnabled = SecurityUtil.isInternalAuthEnabled(cConf);
      TokenManager tokenManager = hasBinding(Key.get(TokenManager.class))
          ? injector.getInstance(TokenManager.class)
          : null;
      Codec<AccessToken> accessTokenCodec = hasBinding(ACCESS_TOKEN_CODEC_KEY)
          ? injector.getInstance(ACCESS_TOKEN_CODEC_KEY)
          : null;
      if (internalAuthEnabled && (tokenManager == null || accessTokenCodec == null)) {
        throw new IllegalStateException(
            "TokenManager and Codec<AccessToken> bindings are required for "
                + "VerifiedPrincipalResolver when internal auth is enabled");
      }
      CredentialCipherService cipherService = hasBinding(Key.get(CredentialCipherService.class))
          ? injector.getInstance(CredentialCipherService.class)
          : new DisabledCredentialCipherService();
      TokenClaimsCodec claimsCodec = hasBinding(Key.get(TokenClaimsCodec.class))
          ? injector.getInstance(TokenClaimsCodec.class)
          : new TokenClaimsCodec();
      return new DefaultVerifiedPrincipalResolver(
          cConf, tokenManager, accessTokenCodec, cipherService, claimsCodec);
    }

    private boolean hasBinding(Key<?> key) {
      return injector.getExistingBinding(key) != null;
    }
  }
}
