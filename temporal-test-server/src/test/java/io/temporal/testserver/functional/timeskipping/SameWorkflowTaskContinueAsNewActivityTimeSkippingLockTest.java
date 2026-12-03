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
 * ScheduleActivity + ContinueAsNew in the <em>same</em> workflow task leaves the activity INITIATED
 * against a terminal run. {@code startActivityTask} skips that task as outdated; without releasing
 * {@code processScheduleActivityTask}, time skipping sticks at 1× forever (timeouts cannot fire
 * while locked).
 */
public class SameWorkflowTaskContinueAsNewActivityTimeSkippingLockTest {
  private static final String TASK_QUEUE = "same-wft-continue-as-new-activity-lock";

  @WorkflowInterface
  public interface SameTaskContinueAsNewWithActivity {
    @WorkflowMethod
    void execute(int generationsLeft);
  }

  public static class SameTaskContinueAsNewWithActivityImpl
      implements SameTaskContinueAsNewWithActivity {
    @Override
    public void execute(int generationsLeft) {
      SleepingActivity activity =
          Workflow.newActivityStub(
              SleepingActivity.class,
              ActivityOptions.newBuilder()
                  .setTaskQueue(TASK_QUEUE)
                  .setStartToCloseTimeout(Duration.ofMinutes(5))
                  .setScheduleToCloseTimeout(Duration.ofMinutes(5))
                  .build());
      // Same workflow task: schedule then continue-as-new (or complete on the last generation).
      Async.procedure(activity::sleep);
      if (generationsLeft > 0) {
        Workflow.continueAsNew(generationsLeft - 1);
      }
    }
  }

  public static class ShortSleepActivity implements SleepingActivity {
    @Override
    public void sleep() {
      try {
        Thread.sleep(200);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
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
    worker.registerWorkflowImplementationTypes(SameTaskContinueAsNewWithActivityImpl.class);
    worker.registerActivitiesImplementations(new ShortSleepActivity());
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
  public void sameWorkflowTaskScheduleAndContinueAsNewDoesNotLeakTimeSkippingLock()
      throws Exception {
    SameTaskContinueAsNewWithActivity workflow =
        workflowClient.newWorkflowStub(
            SameTaskContinueAsNewWithActivity.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId("same-wft-can-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());

    WorkflowClient.start(workflow::execute, 4);
    WorkflowStub.fromTyped(workflow).getResult(30, TimeUnit.SECONDS, Void.class);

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
            + "ms wall — leaked processScheduleActivityTask after same-WFT continue-as-new",
        elapsedMs < 5_000);
  }
}
