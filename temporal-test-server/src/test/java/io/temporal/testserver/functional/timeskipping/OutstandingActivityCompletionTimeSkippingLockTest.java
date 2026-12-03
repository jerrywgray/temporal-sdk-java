package io.temporal.testserver.functional.timeskipping;

import static org.junit.Assert.assertTrue;

import io.temporal.activity.ActivityOptions;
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
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Reproduces the outstanding-activity time-skipping lock leak described by
 * https://github.com/temporalio/sdk-java/issues/1138.
 *
 * <p>{@code processScheduleActivityTask} locks time skipping. Completing the activity after the
 * workflow has already closed fails the owning {@code update} with terminal-state {@code
 * NOT_FOUND}, so {@code completeActivityTask}'s unlock never commits.
 *
 * <p>The workflow stays open until the activity has started, then closes while the activity is
 * still sleeping on the wall clock. Time skipping remains locked so schedule timeouts cannot fire
 * early.
 */
public class OutstandingActivityCompletionTimeSkippingLockTest {
  private static final String TASK_QUEUE = "outstanding-activity-time-skipping-lock";

  @WorkflowInterface
  public interface WorkflowWithRelease {
    @WorkflowMethod
    void execute();

    @SignalMethod
    void release();
  }

  public static class MarkingSleepingActivityImpl implements SleepingActivity {
    private final CountDownLatch started;
    private final AtomicBoolean finished;

    MarkingSleepingActivityImpl(CountDownLatch started, AtomicBoolean finished) {
      this.started = started;
      this.finished = finished;
    }

    @Override
    public void sleep() {
      started.countDown();
      try {
        Thread.sleep(500);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      } finally {
        finished.set(true);
      }
    }
  }

  public static class TestWorkflowImpl implements WorkflowWithRelease {
    private boolean released;

    @Override
    public void execute() {
      SleepingActivity activity =
          Workflow.newActivityStub(
              SleepingActivity.class,
              ActivityOptions.newBuilder()
                  .setTaskQueue(TASK_QUEUE)
                  .setScheduleToCloseTimeout(Duration.ofDays(1))
                  .setStartToCloseTimeout(Duration.ofDays(1))
                  .setScheduleToStartTimeout(Duration.ofDays(1))
                  .build());
      Async.procedure(activity::sleep);
      Workflow.await(() -> released);
    }

    @Override
    public void release() {
      this.released = true;
    }
  }

  private final CountDownLatch activityStarted = new CountDownLatch(1);
  private final AtomicBoolean activityFinished = new AtomicBoolean(false);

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
    worker.registerWorkflowImplementationTypes(TestWorkflowImpl.class);
    worker.registerActivitiesImplementations(
        new MarkingSleepingActivityImpl(activityStarted, activityFinished));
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
  public void activityCompletionAfterWorkflowCloseDoesNotLeakTimeSkippingLock() throws Exception {
    WorkflowWithRelease workflow =
        workflowClient.newWorkflowStub(
            WorkflowWithRelease.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId("outstanding-activity-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());

    WorkflowClient.start(workflow::execute);
    assertTrue(
        "Activity should start while the workflow is still open",
        activityStarted.await(10, TimeUnit.SECONDS));

    workflow.release();
    WorkflowStub.fromTyped(workflow).getResult(10, TimeUnit.SECONDS, Void.class);

    long deadline = System.currentTimeMillis() + 5000;
    while (!activityFinished.get() && System.currentTimeMillis() < deadline) {
      Thread.sleep(20);
    }
    assertTrue("Activity should finish after the workflow closed", activityFinished.get());
    // Allow the failed completeActivityTask update path to settle.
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
