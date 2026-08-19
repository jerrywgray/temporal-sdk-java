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
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Continue-as-new while an activity is still running leaves {@code processScheduleActivityTask}
 * locked on the old (terminal) run. Completing that activity must unlock, or a later Sleep sticks
 * at 1× wall time.
 */
public class ContinueAsNewOutstandingActivityTimeSkippingLockTest {
  private static final String TASK_QUEUE = "continue-as-new-outstanding-activity-lock";

  @WorkflowInterface
  public interface ContinueAsNewWithActivity {
    @WorkflowMethod
    void execute(int generationsLeft);

    @SignalMethod
    void continueNow();
  }

  public static class ContinueAsNewWithActivityImpl implements ContinueAsNewWithActivity {
    private boolean continueNow;

    @Override
    public void execute(int generationsLeft) {
      if (generationsLeft <= 0) {
        return;
      }
      SleepingActivity activity =
          Workflow.newActivityStub(
              SleepingActivity.class,
              ActivityOptions.newBuilder()
                  .setTaskQueue(TASK_QUEUE)
                  .setStartToCloseTimeout(Duration.ofMinutes(5))
                  .setScheduleToCloseTimeout(Duration.ofMinutes(5))
                  .build());
      // Schedule activity, then continue-as-new on a later workflow task while it still runs.
      Async.procedure(activity::sleep);
      Workflow.await(() -> continueNow);
      Workflow.continueAsNew(generationsLeft - 1);
    }

    @Override
    public void continueNow() {
      this.continueNow = true;
    }
  }

  public static class CountingSleepActivity implements SleepingActivity {
    private final AtomicInteger started;
    private final AtomicInteger finished;
    private final CountDownLatch firstStarted;

    CountingSleepActivity(
        AtomicInteger started, AtomicInteger finished, CountDownLatch firstStarted) {
      this.started = started;
      this.finished = finished;
      this.firstStarted = firstStarted;
    }

    @Override
    public void sleep() {
      started.incrementAndGet();
      firstStarted.countDown();
      try {
        Thread.sleep(500);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      } finally {
        finished.incrementAndGet();
      }
    }
  }

  private final AtomicInteger activitiesStarted = new AtomicInteger();
  private final AtomicInteger activitiesFinished = new AtomicInteger();
  private final CountDownLatch firstStarted = new CountDownLatch(1);

  private TestServer.InProcessTestServer server;
  private WorkflowServiceStubs workflowServiceStubs;
  private TestServiceStubs testServiceStubs;
  private WorkflowClient workflowClient;
  private WorkerFactory workerFactory;

  @Before
  public void setUp() {
    activitiesStarted.set(0);
    activitiesFinished.set(0);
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
    worker.registerWorkflowImplementationTypes(ContinueAsNewWithActivityImpl.class);
    worker.registerActivitiesImplementations(
        new CountingSleepActivity(activitiesStarted, activitiesFinished, firstStarted));
    this.workerFactory.start();
  }

  @After
  public void tearDown() {
    this.workerFactory.shutdownNow();
    this.testServiceStubs.shutdownNow();
    this.workflowServiceStubs.shutdownNow();
    this.server.close();
  }

  @Test(timeout = 60000)
  public void continueAsNewWithOutstandingActivityDoesNotLeakTimeSkippingLock() throws Exception {
    ContinueAsNewWithActivity workflow =
        workflowClient.newWorkflowStub(
            ContinueAsNewWithActivity.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId("can-activity-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());

    WorkflowClient.start(workflow::execute, 1);
    assertTrue("activity should start on the first run", firstStarted.await(15, TimeUnit.SECONDS));

    // Continue-as-new while the activity is still sleeping on the wall clock.
    workflow.continueNow();
    WorkflowStub.fromTyped(workflow).getResult(30, TimeUnit.SECONDS, Void.class);

    long deadline = System.currentTimeMillis() + 10_000;
    while (activitiesFinished.get() < 1 && System.currentTimeMillis() < deadline) {
      Thread.sleep(50);
    }
    assertTrue(
        "at least the first-run activity should finish; started="
            + activitiesStarted.get()
            + " finished="
            + activitiesFinished.get(),
        activitiesFinished.get() >= 1);
    // Allow closed-run completion compensation to settle.
    Thread.sleep(500);

    Duration probe = Duration.ofDays(3);
    long startedAt = System.nanoTime();
    testServiceStubs
        .blockingStub()
        .unlockTimeSkippingWithSleep(
            SleepRequest.newBuilder()
                .setDuration(ProtobufTimeUtils.toProtoDuration(probe))
                .build());
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
    assertTrue(
        "Expected "
            + probe
            + " UnlockTimeSkippingWithSleep to skip, but it took "
            + elapsedMs
            + "ms wall — leaked processScheduleActivityTask after continue-as-new",
        elapsedMs < 5_000);
  }
}
