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

package io.cdap.cdap.etl.exec;

import io.cdap.cdap.api.exception.ErrorCategory;
import io.cdap.cdap.api.exception.ErrorCategory.ErrorCategoryEnum;
import io.cdap.cdap.api.exception.ErrorType;
import io.cdap.cdap.api.exception.ProgramFailureException;
import io.cdap.cdap.api.exception.WrappedStageException;
import java.io.IOException;
import org.junit.Assert;
import org.junit.Test;

/**
 * Unit tests for {@link PipeStage#consume(Object)}.
 */
public class PipeStageTest {

  @Test
  public void testConsumePreservesProgramFailureAndFallbackRootCause() {
    ProgramFailureException pfe = new ProgramFailureException.Builder()
        .withErrorCategory(new ErrorCategory(ErrorCategoryEnum.PLUGIN))
        .withErrorType(ErrorType.USER)
        .withErrorMessage("Java class 'java.net.URL' is not allowed during pipeline preview.")
        .withCause(new ClassNotFoundException("java.net.URL"))
        .build();
    WrappedStageException wrapped = new WrappedStageException(pfe, "JavaScript");
    StageFailureException thrown = consumeAndCatch("JavaScript", wrapped);
    Assert.assertTrue(thrown.getMessage().contains("not allowed during pipeline preview"));
    Assert.assertSame(wrapped, thrown.getCause());

    IOException root = new IOException("root cause");
    ProgramFailureException nullMsg = new ProgramFailureException.Builder().withCause(root).build();
    StageFailureException nullMsgThrown = consumeAndCatch("JavaScript", nullMsg);
    Assert.assertTrue(nullMsgThrown.getMessage().contains("root cause"));
    Assert.assertSame(nullMsg, nullMsgThrown.getCause());

    IOException io = new IOException("disk full");
    StageFailureException plain = consumeAndCatch("Sink1", new WrappedStageException(io, "Sink1"));
    Assert.assertTrue(plain.getMessage().contains("disk full"));
    Assert.assertSame(io, plain.getCause());
  }

  private static StageFailureException consumeAndCatch(String stageName, Exception toThrow) {
    PipeStage<String> stage = new PipeStage<String>(stageName) {
      @Override
      protected void consumeInput(String input) throws Exception {
        throw toThrow;
      }

      @Override
      public void destroy() {
        // no-op for test
      }
    };
    try {
      stage.consume("record");
      Assert.fail("Expected StageFailureException");
      return null;
    } catch (StageFailureException e) {
      return e;
    }
  }
}
