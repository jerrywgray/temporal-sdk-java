package io.temporal.testserver.functional.timeskipping;

import static org.junit.Assert.assertTrue;

import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.api.testservice.v1.SleepRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.internal.common.ProtobufTimeUtils;
import io.temporal.serviceclient.TestServiceStubs;
import io.temporal.serviceclient.TestServiceStubsOptions;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.testserver.TestServer;
import io.temporal.testserver.functional.common.TestWorkflows;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import io.temporal.workflow.Async;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Covers a remaining leak: {@code processStartChildWorkflow} locks time skipping on the parent, and
 * {@code childWorkflowStarted} is supposed to unlock it. If the parent is already closed when
 * Started is applied ({@code ParentClosePolicy.ABANDON} + parent exit without awaiting start), the
 * Started update fails with {@code NOT_FOUND} and the unlock never commits.
 *
 * <p>Without compensation, a later {@code Sleep} advances at ~1× wall time.
 */
public class ChildStartedAfterParentCloseTimeSkippingLockTest {
  private static final String TASK_QUEUE = "child-started-after-parent-close-lock";

  @WorkflowInterface
  public interface SignalingChildWorkflow {
    @WorkflowMethod
    void execute();

    @SignalMethod
    void complete();
  }

  /**
   * Starts an abandoned child and returns immediately without waiting for the child to start, so
   * the parent can close before {@code childWorkflowStarted} runs.
   */
  public static class FireAndForgetAbandonedChildParent
      implements TestWorkflows.WorkflowReturnsString {
    @Override
    public String execute() {
      String childWorkflowId = "late-started-child-" + Workflow.randomUUID();
      SignalingChildWorkflow child =
          Workflow.newChildWorkflowStub(
              SignalingChildWorkflow.class,
              ChildWorkflowOptions.newBuilder()
                  .setWorkflowId(childWorkflowId)
                  .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON)
                  .setWorkflowRunTimeout(Duration.ofDays(30))
                  .build());
      Async.procedure(child::execute);
      return childWorkflowId;
    }
  }

  public static class SignalingChildWorkflowImpl implements SignalingChildWorkflow {
    private boolean complete;

    @Override
    public void execute() {
      Workflow.await(() -> complete);
    }

    @Override
    public void complete() {
      this.complete = true;
    }
  }

  private TestServer.InProcessTestServer server;
  private WorkflowServiceStubs workflowServiceStubs;
  private TestServiceStubs testServiceStubs;
  private WorkflowClient workflowClient;
  private WorkerFactory workerFactory;

  @Before
  public void setUp() {
    this.server = TestServer.createServer(true, 0);
    this.workflowServiceStubs =
        WorkflowServiceStubs.newServiceStubs(
            WorkflowServiceStubsOptions.newBuilder().setChannel(server.getChannel()).build());
    this.testServiceStubs =
        TestServiceStubs.newServiceStubs(
            TestServiceStubsOptions.newBuilder()
                .setChannel(workflowServiceStubs.getRawChannel())
                .validateAndBuildWithDefaults());
    this.workflowClient = WorkflowClient.newInstance(workflowServiceStubs);
    this.workerFactory = WorkerFactory.newInstance(workflowClient);
    Worker worker = workerFactory.newWorker(TASK_QUEUE);
    worker.registerWorkflowImplementationTypes(
        FireAndForgetAbandonedChildParent.class, SignalingChildWorkflowImpl.class);
    this.workerFactory.start();
  }

  @After
  public void tearDown() {
    this.workerFactory.shutdownNow();
    this.testServiceStubs.shutdownNow();
    this.workflowServiceStubs.shutdownNow();
    this.server.close();
  }

  @Test(timeout = 30000)
  public void childStartedAfterAbandonedParentCloseDoesNotLeakTimeSkippingLock() throws Exception {
    // Several parents amplify the Started-vs-close race.
    for (int i = 0; i < 5; i++) {
      TestWorkflows.WorkflowReturnsString parent =
          workflowClient.newWorkflowStub(
              TestWorkflows.WorkflowReturnsString.class,
              WorkflowOptions.newBuilder()
                  .setTaskQueue(TASK_QUEUE)
                  .setWorkflowId("fire-forget-parent-" + i + "-" + UUID.randomUUID())
                  .setWorkflowRunTimeout(Duration.ofDays(30))
                  .build());
      WorkflowClient.start(parent::execute);
      String childWorkflowId =
          WorkflowStub.fromTyped(parent).getResult(10, TimeUnit.SECONDS, String.class);

      // Give Started (and any late notify) time to hit the closed parent.
      Thread.sleep(200);

      SignalingChildWorkflow child =
          workflowClient.newWorkflowStub(SignalingChildWorkflow.class, childWorkflowId);
      child.complete();
      WorkflowStub.fromTyped(child).getResult(10, TimeUnit.SECONDS, Void.class);
    }

    Thread.sleep(500);
    assertTimeSkippingStillWorks();
  }

  private void assertTimeSkippingStillWorks() {
    Duration probe = Duration.ofDays(3);
    long started = System.nanoTime();
    testServiceStubs
        .blockingStub()
        .unlockTimeSkippingWithSleep(
            SleepRequest.newBuilder()
                .setDuration(ProtobufTimeUtils.toProtoDuration(probe))
                .build());
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    assertTrue(
        "Expected "
            + probe
            + " UnlockTimeSkippingWithSleep to skip in virtual time, but it took "
            + elapsedMs
            + "ms of wall time. Likely leaked processStartChildWorkflow lock after Started hit a closed parent.",
        elapsedMs < 5_000);
  }
}
