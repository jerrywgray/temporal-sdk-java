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
 * Reproduces a time-skipping lock leak when a child with {@link
 * ParentClosePolicy#PARENT_CLOSE_POLICY_ABANDON} completes after its parent has already closed.
 *
 * <p>The child-close path commits {@code processCompleteWorkflowExecution notify parent} and
 * expects the parent update to unlock it. A terminal parent returns {@code NOT_FOUND}, which is
 * swallowed, so the unlock never commits.
 *
 * <p>Time skipping stays locked for the whole scenario so workflow-run timers cannot fire early.
 * Progress is driven only by workflow tasks and signals.
 */
public class AbandonedChildCompletionTimeSkippingLockTest {
  private static final String TASK_QUEUE = "abandoned-child-time-skipping-lock";

  @WorkflowInterface
  public interface SignalingChildWorkflow {
    @WorkflowMethod
    void execute();

    @SignalMethod
    void complete();
  }

  public static class ParentWorkflowImpl implements TestWorkflows.WorkflowReturnsString {
    @Override
    public String execute() {
      String childWorkflowId = "abandoned-child-" + Workflow.randomUUID();
      ChildWorkflowOptions options =
          ChildWorkflowOptions.newBuilder()
              .setWorkflowId(childWorkflowId)
              .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON)
              // Explicit long timeouts so an accidental unlock cannot race this test via run
              // timeout.
              .setWorkflowRunTimeout(Duration.ofDays(30))
              .build();
      SignalingChildWorkflow child =
          Workflow.newChildWorkflowStub(SignalingChildWorkflow.class, options);
      Async.procedure(child::execute);
      // Wait for start only; do not await completion.
      Workflow.getWorkflowExecution(child).get();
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
        ParentWorkflowImpl.class, SignalingChildWorkflowImpl.class);
    this.workerFactory.start();
  }

  @After
  public void tearDown() {
    this.workerFactory.shutdownNow();
    this.testServiceStubs.shutdownNow();
    this.workflowServiceStubs.shutdownNow();
    this.server.close();
  }

  @Test(timeout = 20000)
  public void childCompletionAfterAbandonedParentCloseDoesNotLeakTimeSkippingLock()
      throws Exception {
    TestWorkflows.WorkflowReturnsString parent =
        workflowClient.newWorkflowStub(
            TestWorkflows.WorkflowReturnsString.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId("abandoned-parent-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());

    WorkflowClient.start(parent::execute);
    String childWorkflowId =
        WorkflowStub.fromTyped(parent).getResult(10, TimeUnit.SECONDS, String.class);

    SignalingChildWorkflow child =
        workflowClient.newWorkflowStub(SignalingChildWorkflow.class, childWorkflowId);
    child.complete();
    WorkflowStub.fromTyped(child).getResult(10, TimeUnit.SECONDS, Void.class);

    // Allow the async parent-notification attempt to run and swallow NOT_FOUND.
    Thread.sleep(500);

    assertTimeSkippingStillWorks();
  }

  private void assertTimeSkippingStillWorks() {
    Duration probe = Duration.ofSeconds(5);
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
            + "ms of wall time. A leaked SelfAdvancingTimerImpl.lockCount keeps sleeping at 1x.",
        elapsedMs < 1000);
  }
}
