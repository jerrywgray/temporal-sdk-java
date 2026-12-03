package io.temporal.testserver.functional.timeskipping;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.google.protobuf.Empty;
import com.google.protobuf.util.Timestamps;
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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Guards against compensating unlocks for closed-workflow child/activity completions over-unlocking
 * {@link io.temporal.internal.testservice.SelfAdvancingTimerImpl}'s global {@code lockCount}.
 *
 * <p>Over-unlock releases the TestService constructor lock and lets the self-advancer jump to
 * far-future timers (workflow run timeout defaults to ~10 years).
 */
public class ClosedWorkflowCompensationNoRunawayTimeSkippingTest {
  private static final String TASK_QUEUE = "closed-workflow-compensation-no-runaway";
  private static final Duration TEN_YEARS = Duration.ofDays(3650);
  private static final Duration ONE_HOUR = Duration.ofHours(1);

  @WorkflowInterface
  public interface CanaryWorkflow {
    @WorkflowMethod
    void execute();

    @SignalMethod
    void release();
  }

  @WorkflowInterface
  public interface SignalingChildWorkflow {
    @WorkflowMethod
    void execute();

    @SignalMethod
    void complete();
  }

  @WorkflowInterface
  public interface ParentWithAbandonedChildAndActivity {
    @WorkflowMethod
    String execute();

    @SignalMethod
    void release();
  }

  public static class CanaryWorkflowImpl implements CanaryWorkflow {
    private boolean released;

    @Override
    public void execute() {
      Workflow.await(() -> released);
    }

    @Override
    public void release() {
      this.released = true;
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
                  .setWorkflowRunTimeout(TEN_YEARS)
                  .build());
      Async.procedure(child::execute);
      Workflow.getWorkflowExecution(child).get();

      SleepingActivity activity =
          Workflow.newActivityStub(
              SleepingActivity.class,
              ActivityOptions.newBuilder()
                  .setTaskQueue(TASK_QUEUE)
                  .setScheduleToCloseTimeout(ONE_HOUR)
                  .setStartToCloseTimeout(ONE_HOUR)
                  .setScheduleToStartTimeout(ONE_HOUR)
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

  public static class CountingSleepActivity implements SleepingActivity {
    private final AtomicInteger started;
    private final AtomicInteger finished;
    private final long sleepMillis;

    CountingSleepActivity(AtomicInteger started, AtomicInteger finished, long sleepMillis) {
      this.started = started;
      this.finished = finished;
      this.sleepMillis = sleepMillis;
    }

    @Override
    public void sleep() {
      started.incrementAndGet();
      try {
        Thread.sleep(sleepMillis);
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
    worker.registerWorkflowImplementationTypes(
        CanaryWorkflowImpl.class,
        SignalingChildWorkflowImpl.class,
        ParentWithAbandonedChildAndActivityImpl.class);
    worker.registerActivitiesImplementations(
        new CountingSleepActivity(activitiesStarted, activitiesFinished, 400));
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
  public void abandonedChildAndOutstandingActivityDoNotRunawayOrLeak() throws Exception {
    CanaryWorkflow canary = startCanary("canary-");
    long beforeMs = currentVirtualTimeMs();

    ParentWithAbandonedChildAndActivity parent = startParent("parent-");
    awaitActivitiesStarted(1);

    parent.release();
    String childWorkflowId =
        WorkflowStub.fromTyped(parent).getResult(10, TimeUnit.SECONDS, String.class);

    completeChild(childWorkflowId);
    awaitActivitiesFinished(1);
    // Let notify-parent and activity-timeout compensation races settle.
    Thread.sleep(1000);

    assertVirtualTimeDidNotRunaway(beforeMs);
    long afterCloseMs = currentVirtualTimeMs();

    assertTimeSkippingStillWorks(Duration.ofDays(3));

    long advanced = currentVirtualTimeMs() - afterCloseMs;
    assertTrue(
        "Expected ~3 virtual days after UnlockTimeSkippingWithSleep, got "
            + Duration.ofMillis(advanced),
        advanced >= Duration.ofDays(3).toMillis() - 1000
            && advanced < Duration.ofDays(4).toMillis());

    // Canary must still be controllable — proves its 10y run timer did not fire.
    canary.release();
    WorkflowStub.fromTyped(canary).getResult(10, TimeUnit.SECONDS, Void.class);
  }

  @Test(timeout = 90000)
  public void busyWorldOfAbandonedChildrenAndActivitiesDoesNotRunaway() throws Exception {
    CanaryWorkflow canary = startCanary("busy-canary-");
    long beforeMs = currentVirtualTimeMs();
    int parents = 4;

    List<ParentWithAbandonedChildAndActivity> parentStubs = new ArrayList<>();
    for (int i = 0; i < parents; i++) {
      parentStubs.add(startParent("busy-parent-" + i + "-"));
    }
    awaitActivitiesStarted(parents);

    List<String> childIds = new ArrayList<>();
    for (ParentWithAbandonedChildAndActivity parent : parentStubs) {
      parent.release();
      childIds.add(WorkflowStub.fromTyped(parent).getResult(15, TimeUnit.SECONDS, String.class));
    }
    for (String childWorkflowId : childIds) {
      completeChild(childWorkflowId);
    }
    awaitActivitiesFinished(parents);
    Thread.sleep(1500);

    assertVirtualTimeDidNotRunaway(beforeMs);
    assertTimeSkippingStillWorks(Duration.ofDays(5));

    canary.release();
    WorkflowStub.fromTyped(canary).getResult(10, TimeUnit.SECONDS, Void.class);
  }

  private CanaryWorkflow startCanary(String idPrefix) {
    CanaryWorkflow canary =
        workflowClient.newWorkflowStub(
            CanaryWorkflow.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId(idPrefix + UUID.randomUUID())
                .setWorkflowRunTimeout(TEN_YEARS)
                .build());
    WorkflowClient.start(canary::execute);
    return canary;
  }

  private ParentWithAbandonedChildAndActivity startParent(String idPrefix) {
    ParentWithAbandonedChildAndActivity parent =
        workflowClient.newWorkflowStub(
            ParentWithAbandonedChildAndActivity.class,
            WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE)
                .setWorkflowId(idPrefix + UUID.randomUUID())
                .setWorkflowRunTimeout(TEN_YEARS)
                .build());
    WorkflowClient.start(parent::execute);
    return parent;
  }

  private void completeChild(String childWorkflowId) throws Exception {
    SignalingChildWorkflow child =
        workflowClient.newWorkflowStub(SignalingChildWorkflow.class, childWorkflowId);
    child.complete();
    WorkflowStub.fromTyped(child).getResult(10, TimeUnit.SECONDS, Void.class);
  }

  private void awaitActivitiesStarted(int count) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 20000;
    while (activitiesStarted.get() < count && System.currentTimeMillis() < deadline) {
      Thread.sleep(20);
    }
    assertEquals(count, activitiesStarted.get());
  }

  private void awaitActivitiesFinished(int count) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 10000;
    while (activitiesFinished.get() < count && System.currentTimeMillis() < deadline) {
      Thread.sleep(20);
    }
    assertEquals(count, activitiesFinished.get());
  }

  private void assertVirtualTimeDidNotRunaway(long beforeMs) {
    long afterMs = currentVirtualTimeMs();
    assertTrue(
        "Virtual time jumped too far after closed-workflow compensation races. before="
            + beforeMs
            + " after="
            + afterMs
            + " deltaDays="
            + Duration.ofMillis(afterMs - beforeMs).toDays(),
        afterMs - beforeMs < Duration.ofDays(2).toMillis());
  }

  private long currentVirtualTimeMs() {
    return Timestamps.toMillis(
        testServiceStubs.blockingStub().getCurrentTime(Empty.getDefaultInstance()).getTime());
  }

  private void assertTimeSkippingStillWorks(Duration probe) {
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
        elapsedMs < 2000);
  }
}
