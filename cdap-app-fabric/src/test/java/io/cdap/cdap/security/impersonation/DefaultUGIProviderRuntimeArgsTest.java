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

package io.cdap.cdap.security.impersonation;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.cdap.cdap.app.store.Store;
import io.cdap.cdap.common.app.RunIds;
import io.cdap.cdap.common.conf.CConfiguration;
import io.cdap.cdap.common.conf.Constants;
import io.cdap.cdap.common.namespace.NamespaceQueryAdmin;
import io.cdap.cdap.internal.app.runtime.SystemArguments;
import io.cdap.cdap.internal.app.store.RunRecordDetail;
import io.cdap.cdap.proto.id.NamespaceId;
import io.cdap.cdap.proto.id.ProgramRunId;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.twill.filesystem.LocationFactory;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit tests for runtime argument handling in {@link DefaultUGIProvider}.
 */
public class DefaultUGIProviderRuntimeArgsTest {

  @Rule
  public TemporaryFolder tempFolder = new TemporaryFolder();

  @Test
  public void testCreateUGIIgnoresBlankRuntimePrincipalOrKeytab() throws Exception {
    CConfiguration cConf = CConfiguration.create();
    cConf.set(Constants.CFG_LOCAL_DATA_DIR, tempFolder.newFolder().getAbsolutePath());

    Store store = mock(Store.class);
    ProgramRunId runId = NamespaceId.DEFAULT.app("app").workflow("wf").run(RunIds.generate());
    RunRecordDetail runRecord = mock(RunRecordDetail.class);
    when(store.getRun(runId)).thenReturn(runRecord);

    DefaultUGIProvider provider = new DefaultUGIProvider(
        cConf, mock(LocationFactory.class), mock(OwnerAdmin.class),
        mock(NamespaceQueryAdmin.class), store);

    String currentShortUser = UserGroupInformation.getCurrentUser().getShortUserName();
    ImpersonationRequest request = new ImpersonationRequest(
        runId, ImpersonatedOpType.OTHER, currentShortUser, null);

    // Blank principal with non-blank keytab must fall back to standard UGI resolution
    when(runRecord.getUserArgs()).thenReturn(ImmutableMap.of(
        SystemArguments.RUNTIME_PRINCIPAL_NAME, "   ",
        SystemArguments.RUNTIME_KEYTAB_PATH, "/nonexistent/keytab"));
    UGIWithPrincipal resultBlankPrincipal = provider.createUGI(request);
    Assert.assertEquals(currentShortUser, resultBlankPrincipal.getPrincipal());
    Assert.assertEquals(UserGroupInformation.getCurrentUser(), resultBlankPrincipal.getUGI());

    // Non-blank principal with blank keytab must fall back to standard UGI resolution
    when(runRecord.getUserArgs()).thenReturn(ImmutableMap.of(
        SystemArguments.RUNTIME_PRINCIPAL_NAME, "victim@EXAMPLE.COM",
        SystemArguments.RUNTIME_KEYTAB_PATH, "  "));
    UGIWithPrincipal resultBlankKeytab = provider.createUGI(request);
    Assert.assertEquals(currentShortUser, resultBlankKeytab.getPrincipal());
    Assert.assertEquals(UserGroupInformation.getCurrentUser(), resultBlankKeytab.getUGI());

    // Null properties map must fall back to standard UGI resolution
    when(runRecord.getUserArgs()).thenReturn(null);
    UGIWithPrincipal resultNullProps = provider.createUGI(request);
    Assert.assertEquals(currentShortUser, resultNullProps.getPrincipal());
    Assert.assertEquals(UserGroupInformation.getCurrentUser(), resultNullProps.getUGI());

    // Missing keytab (null) must fall back to standard UGI resolution
    when(runRecord.getUserArgs()).thenReturn(ImmutableMap.of(
        SystemArguments.RUNTIME_PRINCIPAL_NAME, "victim@EXAMPLE.COM"));
    UGIWithPrincipal resultNullKeytab = provider.createUGI(request);
    Assert.assertEquals(currentShortUser, resultNullKeytab.getPrincipal());
    Assert.assertEquals(UserGroupInformation.getCurrentUser(), resultNullKeytab.getUGI());

    // Missing principal (null) must fall back to standard UGI resolution
    when(runRecord.getUserArgs()).thenReturn(ImmutableMap.of(
        SystemArguments.RUNTIME_KEYTAB_PATH, "/nonexistent/keytab"));
    UGIWithPrincipal resultNullPrincipal = provider.createUGI(request);
    Assert.assertEquals(currentShortUser, resultNullPrincipal.getPrincipal());
    Assert.assertEquals(UserGroupInformation.getCurrentUser(), resultNullPrincipal.getUGI());
  }
}
