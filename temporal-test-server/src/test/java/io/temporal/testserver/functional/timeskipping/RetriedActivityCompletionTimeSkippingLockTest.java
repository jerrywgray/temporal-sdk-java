package io.temporal.testserver.functional.timeskipping;

import static org.junit.Assert.assertTrue;

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import io.temporal.activity.ActivityOptions;
import io.temporal.api.testservice.v1.SleepRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ApplicationFailure;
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
 * {@code failActivityTask} unlocks and marks the original {@code processScheduleActivityTask} lock
 * released, then {@code addActivityRetryTimer} takes a <em>new</em> {@code activityRetryTimer}
 * lock. Completing that retried attempt after the workflow is already closed uses the schedule
 * once-set, so the retry lock is never released and later {@code Sleep} runs at ~1× wall time.
 *
 * <p>This is the consecutive-scenario gap: first chatter fails and retries activities, then closes
 * or continues-as-new; the leftover retry lock poisons the next multi-day skip.
 */
public class RetriedActivityCompletionTimeSkippingLockTest {
  private static final String TASK_QUEUE = "retried-activity-time-skipping-lock";

  @ActivityInterface
  public interface FailThenBlockActivity {
    @ActivityMethod
    void run();
  }

  @WorkflowInterface
  public interface WorkflowWithRelease {
    @WorkflowMethod
    void execute();

    @SignalMethod
    void release();
  }

  public static class FailThenBlockActivityImpl implements FailThenBlockActivity {
    private final CountDownLatch firstAttemptFailed;
    private final CountDownLatch secondAttemptStarted;
    private final CountDownLatch secondAttemptRelease;
    private final AtomicBoolean finished;

    FailThenBlockActivityImpl(
        CountDownLatch firstAttemptFailed,
        CountDownLatch secondAttemptStarted,
        CountDownLatch secondAttemptRelease,
        AtomicBoolean finished) {
      this.firstAttemptFailed = firstAttemptFailed;
      this.secondAttemptStarted = secondAttemptStarted;
      this.secondAttemptRelease = secondAttemptRelease;
      this.finished = finished;
    }

    @Override
    public void run() {
      int attempt = Activity.getExecutionContext().getInfo().getAttempt();
      if (attempt == 1) {
        firstAttemptFailed.countDown();
        throw ApplicationFailure.newFailure("retry", "RetryableFailure");
      }
      secondAttemptStarted.countDown();
      try {
        if (!secondAttemptRelease.await(30, TimeUnit.SECONDS)) {
          throw new RuntimeException("second attempt was not released");
        }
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
      FailThenBlockActivity activity =
          Workflow.newActivityStub(
              FailThenBlockActivity.class,
              ActivityOptions.newBuilder()
                  .setTaskQueue(TASK_QUEUE)
                  .setScheduleToCloseTimeout(Duration.ofDays(1))
                  .setStartToCloseTimeout(Duration.ofDays(1))
                  .setScheduleToStartTimeout(Duration.ofDays(1))
                  .setRetryOptions(
                      RetryOptions.newBuilder()
                          .setMaximumAttempts(3)
                          .setInitialInterval(Duration.ofMillis(10))
                          .setMaximumInterval(Duration.ofMillis(10))
                          .setBackoffCoefficient(1.0)
                          .build())
                  .build());
      Async.procedure(activity::run);
      Workflow.await(() -> released);
    }

    @Override
    public void release() {
      this.released = true;
    }
  }

  private final CountDownLatch firstAttemptFailed = new CountDownLatch(1);
  private final CountDownLatch secondAttemptStarted = new CountDownLatch(1);
  private final CountDownLatch secondAttemptRelease = new CountDownLatch(1);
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
        new FailThenBlockActivityImpl(
            firstAttemptFailed, secondAttemptStarted, secondAttemptRelease, activityFinished));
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
  public void retriedActivityCompletionAfterWorkflowCloseDoesNotLeakTimeSkippingLock()
      throws Exception {
    WorkflowWithRelease workflow =
        workflowClient.newWorkflowStub(
            WorkflowWithRelease.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId("retried-activity-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());

    WorkflowClient.start(workflow::execute);
    assertTrue(
        "first activity attempt should fail so a retry lock can be taken",
        firstAttemptFailed.await(10, TimeUnit.SECONDS));
    assertTrue(
        "retried attempt should start while the workflow is still open",
        secondAttemptStarted.await(10, TimeUnit.SECONDS));

    workflow.release();
    WorkflowStub.fromTyped(workflow).getResult(10, TimeUnit.SECONDS, Void.class);

    secondAttemptRelease.countDown();
    long deadline = System.currentTimeMillis() + 5000;
    while (!activityFinished.get() && System.currentTimeMillis() < deadline) {
      Thread.sleep(20);
    }
    assertTrue("retried activity should finish after the workflow closed", activityFinished.get());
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
            + "ms of wall time. Likely leaked activityRetryTimer lock after a retried activity completed on a closed workflow.",
        elapsedMs < 5_000);
  }
}
