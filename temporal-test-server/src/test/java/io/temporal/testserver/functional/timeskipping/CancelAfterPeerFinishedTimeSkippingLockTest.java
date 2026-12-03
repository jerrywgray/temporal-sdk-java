package io.temporal.testserver.functional.timeskipping;

import static io.temporal.internal.common.InternalUtils.createNormalTaskQueue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.protobuf.util.Timestamps;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.command.v1.CancelTimerCommandAttributes;
import io.temporal.api.command.v1.Command;
import io.temporal.api.command.v1.CompleteWorkflowExecutionCommandAttributes;
import io.temporal.api.command.v1.RequestCancelActivityTaskCommandAttributes;
import io.temporal.api.command.v1.ScheduleActivityTaskCommandAttributes;
import io.temporal.api.command.v1.StartTimerCommandAttributes;
import io.temporal.api.common.v1.ActivityType;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.common.v1.WorkflowType;
import io.temporal.api.enums.v1.CommandType;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.WorkflowTaskFailedCause;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.testservice.v1.SleepRequest;
import io.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest;
import io.temporal.api.workflowservice.v1.PollActivityTaskQueueRequest;
import io.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse;
import io.temporal.api.workflowservice.v1.PollWorkflowTaskQueueRequest;
import io.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse;
import io.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest;
import io.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest;
import io.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse;
import io.temporal.internal.common.ProtobufTimeUtils;
import io.temporal.serviceclient.TestServiceStubs;
import io.temporal.serviceclient.TestServiceStubsOptions;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.testserver.TestServer;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * A workflow task completion that cancels a timer or activity which finished while that task was
 * running, as TypeScript {@code condition(fn, timeout)} does when {@code fn} wins after the timeout
 * already fired. The finish is buffered behind the running task, so the peer is gone from the
 * server's open-timer and open-activity maps. The real server accepts the cancel; the test server
 * used to refuse the completion after moving the workflow task to {@code NONE}, which wedged the
 * run with no timeout, no redelivery and the {@code scheduleWorkflowTask} time-skipping lock held.
 *
 * <p>Drives raw gRPC so the race is deterministic: the test holds the workflow task open while the
 * peer finishes.
 */
public class CancelAfterPeerFinishedTimeSkippingLockTest {
  private static final String NAMESPACE = "default";
  private static final String TASK_QUEUE = "cancel-after-peer-finished-lock";
  private static final String TIMER_ID = "debounce";
  private static final Duration WORKFLOW_TASK_TIMEOUT = Duration.ofSeconds(2);

  private TestServer.InProcessTestServer server;
  private WorkflowServiceStubs workflowServiceStubs;
  private TestServiceStubs testServiceStubs;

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
  }

  @After
  public void tearDown() {
    this.testServiceStubs.shutdownNow();
    this.workflowServiceStubs.shutdownNow();
    this.server.close();
  }

  @Test(timeout = 30000)
  public void cancelingTimerThatFiredDuringTheTaskRecordsTimerCanceled() throws Exception {
    WorkflowExecution execution = startWorkflow();
    PollWorkflowTaskQueueResponse first = pollWorkflowTask();
    completeWorkflowTask(first, startTimer(TIMER_ID, Duration.ofSeconds(1)));
    long timerDeadlineMillis =
        eventTimeMillis(execution, EventType.EVENT_TYPE_TIMER_STARTED) + 1000;

    signal(execution);
    PollWorkflowTaskQueueResponse running = pollWorkflowTask();
    // The open workflow task holds the time-skipping lock, so virtual time moves at wall rate and
    // the timer fires while the task is STARTED. Its TimerFired is buffered behind the task.
    waitForVirtualTimePast(timerDeadlineMillis + 300);
    Thread.sleep(200);

    completeWorkflowTask(running, cancelTimer(TIMER_ID));

    List<EventType> history = eventTypes(execution);
    assertTrue(history.toString(), history.contains(EventType.EVENT_TYPE_TIMER_CANCELED));
    assertFalse(history.toString(), history.contains(EventType.EVENT_TYPE_TIMER_FIRED));
    assertEquals(
        "the dropped fire must not schedule a workflow task of its own: " + history,
        EventType.EVENT_TYPE_TIMER_CANCELED,
        history.get(history.size() - 1));

    signal(execution);
    completeWorkflowTask(pollWorkflowTask(), completeWorkflow());
    assertEquals(
        EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, lastEventType(eventTypes(execution)));
    assertTimeSkippingStillWorks();
  }

  /** The dropped fire is not unhandled work, so the same completion may close the workflow. */
  @Test(timeout = 30000)
  public void cancelingFiredTimerAndCompletingInOneTaskCompletesTheWorkflow() throws Exception {
    WorkflowExecution execution = startWorkflow();
    PollWorkflowTaskQueueResponse first = pollWorkflowTask();
    completeWorkflowTask(first, startTimer(TIMER_ID, Duration.ofSeconds(1)));
    long timerDeadlineMillis =
        eventTimeMillis(execution, EventType.EVENT_TYPE_TIMER_STARTED) + 1000;

    signal(execution);
    PollWorkflowTaskQueueResponse running = pollWorkflowTask();
    waitForVirtualTimePast(timerDeadlineMillis + 300);
    Thread.sleep(200);

    completeWorkflowTask(running, cancelTimer(TIMER_ID), completeWorkflow());

    List<EventType> history = eventTypes(execution);
    assertTrue(history.toString(), history.contains(EventType.EVENT_TYPE_TIMER_CANCELED));
    assertFalse(history.toString(), history.contains(EventType.EVENT_TYPE_TIMER_FIRED));
    assertFalse(history.toString(), history.contains(EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED));
    assertEquals(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, lastEventType(history));
    assertTimeSkippingStillWorks();
  }

  @Test(timeout = 30000)
  public void cancelingUnknownTimerFailsTheWorkflowTaskAndRedelivers() throws Exception {
    WorkflowExecution execution = startWorkflow();
    PollWorkflowTaskQueueResponse first = pollWorkflowTask();

    StatusRuntimeException refused =
        expectRefused(() -> completeWorkflowTask(first, cancelTimer("never-started")));
    assertEquals(Status.Code.INVALID_ARGUMENT, refused.getStatus().getCode());

    List<HistoryEvent> history = history(execution);
    HistoryEvent failed =
        history.stream()
            .filter(e -> e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED)
            .findFirst()
            .orElseThrow(() -> new AssertionError("no WorkflowTaskFailed in " + history));
    assertEquals(
        WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_CANCEL_TIMER_ATTRIBUTES,
        failed.getWorkflowTaskFailedEventAttributes().getCause());

    PollWorkflowTaskQueueResponse redelivered = pollWorkflowTask();
    assertEquals(2, redelivered.getAttempt());
    completeWorkflowTask(redelivered, completeWorkflow());
    assertEquals(
        EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, lastEventType(eventTypes(execution)));
    assertTimeSkippingStillWorks();
  }

  @Test(timeout = 30000)
  public void cancelingActivityThatFinishedDuringTheTaskRecordsCancelRequested() throws Exception {
    WorkflowExecution execution = startWorkflow();
    PollWorkflowTaskQueueResponse first = pollWorkflowTask();
    completeWorkflowTask(first, scheduleActivity("activity-1"));
    long scheduledEventId = eventId(execution, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED);
    PollActivityTaskQueueResponse activityTask = pollActivityTask();

    signal(execution);
    PollWorkflowTaskQueueResponse running = pollWorkflowTask();
    // The activity completes while the task is STARTED, so its finish is buffered behind it.
    workflowServiceStubs
        .blockingStub()
        .respondActivityTaskCompleted(
            RespondActivityTaskCompletedRequest.newBuilder()
                .setNamespace(NAMESPACE)
                .setTaskToken(activityTask.getTaskToken())
                .build());

    completeWorkflowTask(running, requestCancelActivity(scheduledEventId));

    List<EventType> history = eventTypes(execution);
    int cancelRequested = history.indexOf(EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED);
    int completed = history.indexOf(EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED);
    assertTrue(history.toString(), cancelRequested > 0 && completed > cancelRequested);

    completeWorkflowTask(pollWorkflowTask(), completeWorkflow());
    assertEquals(
        EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, lastEventType(eventTypes(execution)));
    assertTimeSkippingStillWorks();
  }

  /**
   * A command refused after the workflow task moved to {@code NONE}, here a duplicate timer id,
   * which no pre-check catches. The task must stay {@code STARTED} so its start-to-close timeout
   * redelivers it and releases the lock.
   */
  @Test(timeout = 30000)
  public void refusedCompletionLeavesTheTaskToTimeOutAndRedeliver() throws Exception {
    WorkflowExecution execution = startWorkflow();
    PollWorkflowTaskQueueResponse first = pollWorkflowTask();
    completeWorkflowTask(first, startTimer(TIMER_ID, Duration.ofDays(1)));

    signal(execution);
    PollWorkflowTaskQueueResponse running = pollWorkflowTask();
    StatusRuntimeException refused =
        expectRefused(
            () -> completeWorkflowTask(running, startTimer(TIMER_ID, Duration.ofDays(1))));
    assertEquals(Status.Code.FAILED_PRECONDITION, refused.getStatus().getCode());

    PollWorkflowTaskQueueResponse redelivered = pollWorkflowTask();
    assertTrue(eventTypes(execution).contains(EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT));
    completeWorkflowTask(redelivered, completeWorkflow());
    assertEquals(
        EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, lastEventType(eventTypes(execution)));
    assertTimeSkippingStillWorks();
  }

  private WorkflowExecution startWorkflow() {
    String workflowId = "cancel-after-peer-finished-" + UUID.randomUUID();
    StartWorkflowExecutionResponse response =
        workflowServiceStubs
            .blockingStub()
            .startWorkflowExecution(
                StartWorkflowExecutionRequest.newBuilder()
                    .setRequestId(UUID.randomUUID().toString())
                    .setNamespace(NAMESPACE)
                    .setWorkflowId(workflowId)
                    .setWorkflowType(WorkflowType.newBuilder().setName("rawWorkflow"))
                    .setTaskQueue(createNormalTaskQueue(TASK_QUEUE))
                    .setWorkflowRunTimeout(ProtobufTimeUtils.toProtoDuration(Duration.ofDays(30)))
                    .setWorkflowTaskTimeout(
                        ProtobufTimeUtils.toProtoDuration(WORKFLOW_TASK_TIMEOUT))
                    .build());
    return WorkflowExecution.newBuilder()
        .setWorkflowId(workflowId)
        .setRunId(response.getRunId())
        .build();
  }

  private PollWorkflowTaskQueueResponse pollWorkflowTask() {
    return workflowServiceStubs
        .blockingStub()
        .pollWorkflowTaskQueue(
            PollWorkflowTaskQueueRequest.newBuilder()
                .setNamespace(NAMESPACE)
                .setTaskQueue(createNormalTaskQueue(TASK_QUEUE))
                .build());
  }

  private PollActivityTaskQueueResponse pollActivityTask() {
    return workflowServiceStubs
        .blockingStub()
        .pollActivityTaskQueue(
            PollActivityTaskQueueRequest.newBuilder()
                .setNamespace(NAMESPACE)
                .setTaskQueue(createNormalTaskQueue(TASK_QUEUE))
                .build());
  }

  private void completeWorkflowTask(PollWorkflowTaskQueueResponse task, Command... commands) {
    workflowServiceStubs
        .blockingStub()
        .respondWorkflowTaskCompleted(
            RespondWorkflowTaskCompletedRequest.newBuilder()
                .setNamespace(NAMESPACE)
                .setTaskToken(task.getTaskToken())
                .addAllCommands(Arrays.asList(commands))
                .build());
  }

  private void signal(WorkflowExecution execution) {
    workflowServiceStubs
        .blockingStub()
        .signalWorkflowExecution(
            SignalWorkflowExecutionRequest.newBuilder()
                .setNamespace(NAMESPACE)
                .setWorkflowExecution(execution)
                .setSignalName("wake")
                .build());
  }

  private static Command startTimer(String timerId, Duration timeout) {
    return Command.newBuilder()
        .setCommandType(CommandType.COMMAND_TYPE_START_TIMER)
        .setStartTimerCommandAttributes(
            StartTimerCommandAttributes.newBuilder()
                .setTimerId(timerId)
                .setStartToFireTimeout(ProtobufTimeUtils.toProtoDuration(timeout)))
        .build();
  }

  private static Command cancelTimer(String timerId) {
    return Command.newBuilder()
        .setCommandType(CommandType.COMMAND_TYPE_CANCEL_TIMER)
        .setCancelTimerCommandAttributes(
            CancelTimerCommandAttributes.newBuilder().setTimerId(timerId))
        .build();
  }

  private static Command scheduleActivity(String activityId) {
    return Command.newBuilder()
        .setCommandType(CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK)
        .setScheduleActivityTaskCommandAttributes(
            ScheduleActivityTaskCommandAttributes.newBuilder()
                .setActivityId(activityId)
                .setActivityType(ActivityType.newBuilder().setName("rawActivity"))
                .setTaskQueue(createNormalTaskQueue(TASK_QUEUE))
                .setStartToCloseTimeout(ProtobufTimeUtils.toProtoDuration(Duration.ofHours(1))))
        .build();
  }

  private static Command requestCancelActivity(long scheduledEventId) {
    return Command.newBuilder()
        .setCommandType(CommandType.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK)
        .setRequestCancelActivityTaskCommandAttributes(
            RequestCancelActivityTaskCommandAttributes.newBuilder()
                .setScheduledEventId(scheduledEventId))
        .build();
  }

  private static Command completeWorkflow() {
    return Command.newBuilder()
        .setCommandType(CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION)
        .setCompleteWorkflowExecutionCommandAttributes(
            CompleteWorkflowExecutionCommandAttributes.getDefaultInstance())
        .build();
  }

  private static StatusRuntimeException expectRefused(Runnable completion) {
    try {
      completion.run();
    } catch (StatusRuntimeException e) {
      return e;
    }
    fail("expected the workflow task completion to be refused");
    throw new AssertionError("unreachable");
  }

  private List<HistoryEvent> history(WorkflowExecution execution) {
    return workflowServiceStubs
        .blockingStub()
        .getWorkflowExecutionHistory(
            GetWorkflowExecutionHistoryRequest.newBuilder()
                .setNamespace(NAMESPACE)
                .setExecution(execution)
                .build())
        .getHistory()
        .getEventsList();
  }

  private List<EventType> eventTypes(WorkflowExecution execution) {
    return history(execution).stream().map(HistoryEvent::getEventType).collect(Collectors.toList());
  }

  private static EventType lastEventType(List<EventType> history) {
    return history.get(history.size() - 1);
  }

  private HistoryEvent event(WorkflowExecution execution, EventType type) {
    return history(execution).stream()
        .filter(e -> e.getEventType() == type)
        .findFirst()
        .orElseThrow(() -> new AssertionError("no " + type));
  }

  private long eventId(WorkflowExecution execution, EventType type) {
    return event(execution, type).getEventId();
  }

  private long eventTimeMillis(WorkflowExecution execution, EventType type) {
    return Timestamps.toMillis(event(execution, type).getEventTime());
  }

  private void waitForVirtualTimePast(long virtualMillis) throws InterruptedException {
    while (Timestamps.toMillis(
            testServiceStubs
                .blockingStub()
                .getCurrentTime(com.google.protobuf.Empty.getDefaultInstance())
                .getTime())
        < virtualMillis) {
      Thread.sleep(50);
    }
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
            + "ms of wall time. Likely leaked the scheduleWorkflowTask lock of a refused workflow"
            + " task completion.",
        elapsedMs < 5_000);
  }
}
