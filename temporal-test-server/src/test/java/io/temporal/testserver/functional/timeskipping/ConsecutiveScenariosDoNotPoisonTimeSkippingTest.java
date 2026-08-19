package io.temporal.testserver.functional.timeskipping;

import static org.junit.Assert.assertTrue;

import io.temporal.activity.ActivityOptions;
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
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Long-lived test server survives one full chatter + multi-day sleep round, then must still
 * time-skip on later rounds. Leftover ABANDON children, continue-as-new collectors, and outstanding
 * activities are left in flight across Sleep boundaries the way a busy application workload leaves
 * them.
 */
public class ConsecutiveScenariosDoNotPoisonTimeSkippingTest {
  private static final String TASK_QUEUE = "consecutive-scenarios-time-skipping";
  private static final Duration THREE_DAYS = Duration.ofDays(3);

  @WorkflowInterface
  public interface SignalingChildWorkflow {
    @WorkflowMethod
    void execute();

    @SignalMethod
    void complete();
  }

  /** Fire-and-forget ABANDON children then continue-as-new — background-collector shape. */
  @WorkflowInterface
  public interface ContinueAsNewCollector {
    @WorkflowMethod
    void execute(int generationsLeft, int childrenPerGeneration, String idPrefix);
  }

  /** Continues-as-new while an activity is still running on the old run. */
  @WorkflowInterface
  public interface ContinueAsNewWithOutstandingActivity {
    @WorkflowMethod
    void execute(int generationsLeft);
  }

  @WorkflowInterface
  public interface ParentWithAbandonedChildAndActivity {
    @WorkflowMethod
    String execute();

    @SignalMethod
    void release();
  }

  @WorkflowInterface
  public interface FireAndForgetAbandonedChildParent {
    @WorkflowMethod
    String execute();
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

  public static class ContinueAsNewCollectorImpl implements ContinueAsNewCollector {
    @Override
    public void execute(int generationsLeft, int childrenPerGeneration, String idPrefix) {
      for (int i = 0; i < childrenPerGeneration; i++) {
        String childWorkflowId = idPrefix + "-g" + generationsLeft + "-c" + i;
        SignalingChildWorkflow child =
            Workflow.newChildWorkflowStub(
                SignalingChildWorkflow.class,
                ChildWorkflowOptions.newBuilder()
                    .setWorkflowId(childWorkflowId)
                    .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON)
                    .setWorkflowRunTimeout(Duration.ofDays(30))
                    .build());
        Async.procedure(child::execute);
      }
      if (generationsLeft > 0) {
        Workflow.continueAsNew(generationsLeft - 1, childrenPerGeneration, idPrefix);
      }
    }
  }

  @io.temporal.activity.ActivityInterface
  public interface BackgroundSleepActivity {
    @io.temporal.activity.ActivityMethod
    void backgroundSleep();
  }

  public static class BackgroundSleepActivityImpl implements BackgroundSleepActivity {
    @Override
    public void backgroundSleep() {
      try {
        Thread.sleep(300);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
    }
  }

  public static class ContinueAsNewWithOutstandingActivityImpl
      implements ContinueAsNewWithOutstandingActivity {
    @Override
    public void execute(int generationsLeft) {
      BackgroundSleepActivity activity =
          Workflow.newActivityStub(
              BackgroundSleepActivity.class,
              ActivityOptions.newBuilder()
                  .setStartToCloseTimeout(Duration.ofMinutes(5))
                  .setScheduleToCloseTimeout(Duration.ofMinutes(5))
                  .build());
      Async.procedure(activity::backgroundSleep);
      if (generationsLeft > 0) {
        Workflow.continueAsNew(generationsLeft - 1);
      }
    }
  }

  public static class FireAndForgetAbandonedChildParentImpl
      implements FireAndForgetAbandonedChildParent {
    @Override
    public String execute() {
      String childWorkflowId = "fire-forget-child-" + Workflow.randomUUID();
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

  public static class ParentWithAbandonedChildAndActivityImpl
      implements ParentWithAbandonedChildAndActivity {
    private boolean released;

    @Override
    public String execute() {
      String childWorkflowId = "abandoned-child-" + Workflow.randomUUID();
      SignalingChildWorkflow child =
          Workflow.newChildWorkflowStub(
              SignalingChildWorkflow.class,
              ChildWorkflowOptions.newBuilder()
                  .setWorkflowId(childWorkflowId)
                  .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON)
                  .setWorkflowRunTimeout(Duration.ofDays(30))
                  .build());
      Async.procedure(child::execute);
      Workflow.getWorkflowExecution(child).get();

      SleepingActivity activity =
          Workflow.newActivityStub(
              SleepingActivity.class,
              ActivityOptions.newBuilder()
                  .setStartToCloseTimeout(Duration.ofSeconds(30))
                  .setScheduleToCloseTimeout(Duration.ofMinutes(5))
                  .build());
      Async.procedure(activity::sleep);

      Workflow.await(() -> released);
      return childWorkflowId;
    }

    @Override
    public void release() {
      this.released = true;
    }
  }

  public static class LatchSleepActivity implements SleepingActivity {
    private final AtomicInteger started;
    private final AtomicReference<CountDownLatch> finished;

    LatchSleepActivity(AtomicInteger started, AtomicReference<CountDownLatch> finished) {
      this.started = started;
      this.finished = finished;
    }

    @Override
    public void sleep() {
      started.incrementAndGet();
      try {
        Thread.sleep(300);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      } finally {
        CountDownLatch latch = finished.get();
        if (latch != null) {
          latch.countDown();
        }
      }
    }
  }

  private final AtomicInteger activitiesStarted = new AtomicInteger();
  private final AtomicReference<CountDownLatch> activitiesFinished = new AtomicReference<>();
  private final ConcurrentLinkedQueue<String> abandonedChildIds = new ConcurrentLinkedQueue<>();

  private TestServer.InProcessTestServer server;
  private WorkflowServiceStubs workflowServiceStubs;
  private TestServiceStubs testServiceStubs;
  private WorkflowClient workflowClient;
  private WorkerFactory workerFactory;

  @Before
  public void setUp() {
    activitiesStarted.set(0);
    activitiesFinished.set(new CountDownLatch(1));
    abandonedChildIds.clear();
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
        ParentWithAbandonedChildAndActivityImpl.class,
        FireAndForgetAbandonedChildParentImpl.class,
        ContinueAsNewCollectorImpl.class,
        ContinueAsNewWithOutstandingActivityImpl.class,
        SignalingChildWorkflowImpl.class);
    worker.registerActivitiesImplementations(
        new LatchSleepActivity(activitiesStarted, activitiesFinished),
        new BackgroundSleepActivityImpl());
    this.workerFactory.start();
  }

  @After
  public void tearDown() {
    this.workerFactory.shutdownNow();
    this.testServiceStubs.shutdownNow();
    this.workflowServiceStubs.shutdownNow();
    this.server.close();
  }

  @Test(timeout = 180000)
  public void secondScenarioSleepStillTimeSkipsOnSameServer() throws Exception {
    int collectorGenerations = 6;
    int childrenPerGeneration = 4;
    String collectorPrefix = "collector-child-" + UUID.randomUUID();

    ContinueAsNewCollector collector =
        workflowClient.newWorkflowStub(
            ContinueAsNewCollector.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId("collector-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());
    WorkflowClient.start(
        collector::execute, collectorGenerations, childrenPerGeneration, collectorPrefix);

    runMixedChatterRound("round1-");
    WorkflowStub.fromTyped(collector).getResult(60, TimeUnit.SECONDS, Void.class);
    assertTimeSkippingStillWorks("after round 1 sleep A");
    assertTimeSkippingStillWorks("after round 1 sleep B");
    assertTimeSkippingStillWorks("after round 1 sleep C");

    String collectorPrefix2 = "collector2-child-" + UUID.randomUUID();
    ContinueAsNewCollector collector2 =
        workflowClient.newWorkflowStub(
            ContinueAsNewCollector.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId("collector2-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());
    WorkflowClient.start(
        collector2::execute, collectorGenerations, childrenPerGeneration, collectorPrefix2);

    runMixedChatterRound("round2-");
    WorkflowStub.fromTyped(collector2).getResult(60, TimeUnit.SECONDS, Void.class);
    assertTimeSkippingStillWorks("after round 2 sleep A");
    assertTimeSkippingStillWorks("after round 2 sleep B");
    assertTimeSkippingStillWorks("after round 2 sleep C");

    completeAbandonedChildren();
    for (String prefix : new String[] {collectorPrefix, collectorPrefix2}) {
      for (int g = 0; g <= collectorGenerations; g++) {
        for (int c = 0; c < childrenPerGeneration; c++) {
          try {
            completeChild(prefix + "-g" + g + "-c" + c);
          } catch (Exception ignored) {
          }
        }
      }
    }
  }

  private void runMixedChatterRound(String idPrefix) throws Exception {
    for (int i = 0; i < 3; i++) {
      FireAndForgetAbandonedChildParent parent =
          workflowClient.newWorkflowStub(
              FireAndForgetAbandonedChildParent.class,
              WorkflowOptions.newBuilder()
                  .setTaskQueue(TASK_QUEUE)
                  .setWorkflowId(idPrefix + "fire-forget-" + i + "-" + UUID.randomUUID())
                  .setWorkflowRunTimeout(Duration.ofDays(30))
                  .build());
      abandonedChildIds.add(parent.execute());
    }

    // Same-WFT schedule + continue-as-new (the Phase-6 poison after a successful first round).
    ContinueAsNewWithOutstandingActivity canActivity =
        workflowClient.newWorkflowStub(
            ContinueAsNewWithOutstandingActivity.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId(idPrefix + "can-activity-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());
    WorkflowClient.start(canActivity::execute, 4);
    WorkflowStub.fromTyped(canActivity).getResult(30, TimeUnit.SECONDS, Void.class);

    activitiesFinished.set(new CountDownLatch(1));
    ParentWithAbandonedChildAndActivity mixed =
        workflowClient.newWorkflowStub(
            ParentWithAbandonedChildAndActivity.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId(idPrefix + "mixed-" + UUID.randomUUID())
                .setWorkflowRunTimeout(Duration.ofDays(30))
                .build());
    int wantStarted = activitiesStarted.get() + 1;
    WorkflowClient.start(mixed::execute);
    awaitActivitiesStarted(wantStarted);
    mixed.release();
    String mixedChild = WorkflowStub.fromTyped(mixed).getResult(30, TimeUnit.SECONDS, String.class);
    abandonedChildIds.add(mixedChild);
    assertTrue(
        "mixed parent activity should finish",
        activitiesFinished.get().await(15, TimeUnit.SECONDS));
  }

  private void completeAbandonedChildren() throws Exception {
    String id;
    while ((id = abandonedChildIds.poll()) != null) {
      try {
        completeChild(id);
      } catch (Exception ignored) {
        // Already completed or timed out.
      }
    }
  }

  private void completeChild(String childWorkflowId) throws Exception {
    SignalingChildWorkflow child =
        workflowClient.newWorkflowStub(SignalingChildWorkflow.class, childWorkflowId);
    child.complete();
    WorkflowStub.fromTyped(child).getResult(15, TimeUnit.SECONDS, Void.class);
  }

  private void awaitActivitiesStarted(int count) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 20_000;
    while (activitiesStarted.get() < count && System.currentTimeMillis() < deadline) {
      Thread.sleep(50);
    }
    assertTrue(
        "activities started=" + activitiesStarted.get() + " want>=" + count,
        activitiesStarted.get() >= count);
  }

  private void assertTimeSkippingStillWorks(String label) {
    Duration probe = THREE_DAYS;
    long started = System.nanoTime();
    testServiceStubs
        .blockingStub()
        .unlockTimeSkippingWithSleep(
            SleepRequest.newBuilder()
                .setDuration(ProtobufTimeUtils.toProtoDuration(probe))
                .build());
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    assertTrue(
        label
            + ": Expected "
            + probe
            + " UnlockTimeSkippingWithSleep to skip, but it took "
            + elapsedMs
            + "ms wall — classic 1x lock leak on a reused server",
        elapsedMs < 5_000);
  }
}
