package io.temporal.testserver.functional.timeskipping;

import static org.junit.Assert.assertTrue;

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
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import io.temporal.workflow.Async;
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
 * {@code processSignalExternalWorkflowExecution} locks time skipping. The matching unlock lives in
 * {@code completeSignalExternalWorkflowExecution} / {@code failSignalExternalWorkflowExecution}. If
 * the caller closes in the same workflow task as the signal (fire-and-forget + return, or signal +
 * continue-as-new), that update hits terminal {@code NOT_FOUND} and the unlock never commits.
 */
public class SignalExternalAfterCallerCloseTimeSkippingLockTest {
  private static final String TASK_QUEUE = "signal-external-after-caller-close-lock";

  @WorkflowInterface
  public interface FireAndForgetMissingSignalParent {
    @WorkflowMethod
    void execute();
  }

  public static class FireAndForgetMissingSignalParentImpl
      implements FireAndForgetMissingSignalParent {
    @Override
    public void execute() {
      Async.procedure(
          () ->
              Workflow.newUntypedExternalWorkflowStub("missing-" + Workflow.randomUUID())
                  .signal("go"));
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
    worker.registerWorkflowImplementationTypes(FireAndForgetMissingSignalParentImpl.class);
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
  public void signalExternalAfterCallerCloseDoesNotLeakTimeSkippingLock() throws Exception {
    for (int i = 0; i < 5; i++) {
      FireAndForgetMissingSignalParent parent =
          workflowClient.newWorkflowStub(
              FireAndForgetMissingSignalParent.class,
              WorkflowOptions.newBuilder()
                  .setTaskQueue(TASK_QUEUE)
                  .setWorkflowId("signal-external-parent-" + i + "-" + UUID.randomUUID())
                  .setWorkflowRunTimeout(Duration.ofDays(30))
                  .build());
      WorkflowClient.start(parent::execute);
      WorkflowStub.fromTyped(parent).getResult(10, TimeUnit.SECONDS, Void.class);
      Thread.sleep(200);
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
            + "ms of wall time. Likely leaked processSignalExternalWorkflowExecution lock after the caller closed.",
        elapsedMs < 5_000);
  }
}
