package io.temporal.testserver.functional.timeskipping;

import static org.junit.Assert.assertTrue;

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import io.temporal.activity.ActivityOptions;
import io.temporal.api.testservice.v1.SleepRequest;
import io.temporal.client.ActivityCompletionClient;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.common.RetryOptions;
import io.temporal.internal.common.ProtobufTimeUtils;
import io.temporal.serviceclient.TestServiceStubs;
import io.temporal.serviceclient.TestServiceStubsOptions;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.testserver.TestServer;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Async-status-polling shape: the activity uses async completion and a short heartbeat timeout.
 * Catch-up can outlive the heartbeat; the worker then completes the original attempt after the
 * server has already timed it out and taken an {@code activityRetryTimer} lock.
 *
 * <p>That complete fails with {@code NOT_FOUND} while the workflow is still open, so
 * closed-workflow compensation does not run. If the retry lock is not released, later {@code Sleep}
 * stays at ~1×.
 */
public class HeartbeatTimeoutAsyncCompletionTimeSkippingLockTest {
  private static final String TASK_QUEUE = "heartbeat-timeout-async-completion-lock";

  @ActivityInterface
  public interface AsyncHeartbeatActivity {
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

  public static class AsyncHeartbeatActivityImpl implements AsyncHeartbeatActivity {
    private final CountDownLatch started;
    private final AtomicReference<byte[]> taskToken;

    AsyncHeartbeatActivityImpl(CountDownLatch started, AtomicReference<byte[]> taskToken) {
      this.started = started;
      this.taskToken = taskToken;
    }

    @Override
    public void run() {
      int attempt = Activity.getExecutionContext().getInfo().getAttempt();
      if (attempt == 1) {
        taskToken.set(Activity.getExecutionContext().getInfo().getTaskToken());
        Activity.getExecutionContext().doNotCompleteOnReturn();
        started.countDown();
        return;
      }
    }
  }

  public static class TestWorkflowImpl implements WorkflowWithRelease {
    private boolean released;

    @Override
    public void execute() {
      AsyncHeartbeatActivity activity =
          Workflow.newActivityStub(
              AsyncHeartbeatActivity.class,
              ActivityOptions.newBuilder()
                  .setTaskQueue(TASK_QUEUE)
                  .setScheduleToCloseTimeout(Duration.ofDays(1))
                  .setStartToCloseTimeout(Duration.ofDays(1))
                  .setHeartbeatTimeout(Duration.ofMillis(200))
                  .setRetryOptions(
                      RetryOptions.newBuilder()
                          .setMaximumAttempts(3)
                          .setInitialInterval(Duration.ofMillis(50))
                          .setMaximumInterval(Duration.ofMillis(50))
                          .setBackoffCoefficient(1.0)
                          .build())
                  .build());
      activity.run();
      Workflow.await(() -> released);
    }

    @Override
    public void release() {
      this.released = true;
    }
  }

  private final CountDownLatch activityStarted = new CountDownLatch(1);
  private final AtomicReference<byte[]> taskToken = new AtomicReference<>();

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
        new AsyncHeartbeatActivityImpl(activityStarted, taskToken));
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
  public void staleAsyncCompleteAfterHeartbeatTimeoutDoesNotLeakTimeSkippingLock()
      throws Exception {
    WorkflowWithRelease workflow =
        workflowClient.newWorkflowStub(
            WorkflowWithRelease.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId("heartbeat-async-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());

    WorkflowClient.start(workflow::execute);
    assertTrue(
        "Activity should start and return without completing",
        activityStarted.await(10, TimeUnit.SECONDS));

    // Let the heartbeat timeout fire and the retry timer take its lock.
    Thread.sleep(600);

    ActivityCompletionClient completionClient = workflowClient.newActivityCompletionClient();
    try {
      completionClient.complete(taskToken.get(), null);
    } catch (RuntimeException ignored) {
      // Stale complete of the timed-out attempt is the race under test.
    }

    workflow.release();
    io.temporal.client.WorkflowStub.fromTyped(workflow).getResult(10, TimeUnit.SECONDS, Void.class);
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
