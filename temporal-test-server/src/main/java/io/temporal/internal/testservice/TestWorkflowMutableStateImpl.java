package io.temporal.internal.testservice;

import static io.temporal.api.enums.v1.EventType.*;
import static io.temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.*;
import static io.temporal.internal.common.LinkConverter.workflowEventToNexusLink;
import static io.temporal.internal.testservice.CronUtils.getBackoffInterval;
import static io.temporal.internal.testservice.StateMachines.*;
import static io.temporal.internal.testservice.StateUtils.mergeMemo;
import static io.temporal.internal.testservice.TestServiceRetryState.validateAndOverrideRetryPolicy;
import static io.temporal.internal.testservice.TestWorkflowStore.BUFFERED_EVENT_ID;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.grpc.Deadline;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.command.v1.*;
import io.temporal.api.common.v1.*;
import io.temporal.api.enums.v1.*;
import io.temporal.api.errordetails.v1.QueryFailedFailure;
import io.temporal.api.failure.v1.ApplicationFailureInfo;
import io.temporal.api.failure.v1.CanceledFailureInfo;
import io.temporal.api.failure.v1.Failure;
import io.temporal.api.history.v1.*;
import io.temporal.api.nexus.v1.Endpoint;
import io.temporal.api.nexus.v1.StartOperationResponse;
import io.temporal.api.protocol.v1.Message;
import io.temporal.api.query.v1.QueryRejected;
import io.temporal.api.query.v1.WorkflowQueryResult;
import io.temporal.api.sdk.v1.UserMetadata;
import io.temporal.api.taskqueue.v1.StickyExecutionAttributes;
import io.temporal.api.update.v1.*;
import io.temporal.api.workflow.v1.*;
import io.temporal.api.workflowservice.v1.*;
import io.temporal.common.converter.DefaultDataConverter;
import io.temporal.failure.ServerFailure;
import io.temporal.internal.common.ProtoEnumNameUtils;
import io.temporal.internal.common.ProtobufTimeUtils;
import io.temporal.internal.common.WorkflowExecutionUtils;
import io.temporal.serviceclient.StatusUtils;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class TestWorkflowMutableStateImpl implements TestWorkflowMutableState {
  static final Failure FAILED_UPDATE_ON_WF_COMPLETION =
      Failure.newBuilder()
          .setMessage(
              "Workflow Update failed because the Workflow completed before the Update completed.")
          .setSource("Server")
          .setApplicationFailureInfo(
              ApplicationFailureInfo.newBuilder()
                  .setType("AcceptedUpdateCompletedWorkflow")
                  .setNonRetryable(true)
                  .build())
          .build();

  /**
   * If the implementation throws an exception, changes accumulated in the RequestContext will not
   * be committed.
   */
  @FunctionalInterface
  private interface UpdateProcedure {
    void apply(RequestContext ctx);
  }

  private static final Logger log = LoggerFactory.getLogger(TestWorkflowMutableStateImpl.class);

  private final Lock lock = new ReentrantLock();
  private final SelfAdvancingTimer timerService;
  private final LongSupplier clock;
  private final ExecutionId executionId;

  /** Parent workflow if this workflow was started as a child workflow. */
  private final Optional<TestWorkflowMutableState> parent;

  private final OptionalLong parentChildInitiatedEventId;
  private final TestWorkflowStore store;
  private final TestVisibilityStore visibilityStore;
  private final TestNexusEndpointStore nexusEndpointStore;
  private final TestWorkflowService service;
  private final CommandVerifier commandVerifier;

  private final StartWorkflowExecutionRequest startRequest;
  private long nextEventId = 1;
  private final Map<Long, StateMachine<ActivityTaskData>> activities = new HashMap<>();
  private final Map<String, Long> activityById = new HashMap<>();

  /**
   * Tracks {@code processScheduleActivityTask} locks that have already been released.
   *
   * <p>Completion, cancel, fail, and multiple activity timeout callbacks can all race against a
   * closed workflow. Without once-only accounting, compensating unlocks drive {@code lockCount} to
   * zero too early and the self-advancing timer jumps to far-future timers (workflow run timeout
   * defaults to ~10 years).
   */
  private final Set<Long> releasedScheduleActivityTimeSkippingLocks = ConcurrentHashMap.newKeySet();

  /**
   * {@code addActivityRetryTimer} takes a fresh {@code activityRetryTimer} lock after {@code
   * failActivityTask} / {@code timeoutActivity} have already released the original schedule lock.
   * Completing that retried attempt on a closed workflow cannot use the schedule once-set, so track
   * the replacement lock separately.
   */
  private final Set<Long> heldActivityRetryTimeSkippingLocks = ConcurrentHashMap.newKeySet();

  /**
   * Tracks {@code processSignalExternalWorkflowExecution} locks that have already been released.
   *
   * <p>Complete/fail of the signal is a later update. If the caller is already terminal, that
   * update never commits its unlock.
   */
  private final Set<String> releasedSignalExternalTimeSkippingLocks = ConcurrentHashMap.newKeySet();

  /**
   * Tracks {@code processStartChildWorkflow} locks that have already been released.
   *
   * <p>If the parent is already closed when {@code childWorkflowStarted} runs, the Started update
   * fails with {@code NOT_FOUND} and the unlock inside that update never commits. Compensate at
   * most once per initiatedEventId.
   */
  private final Set<Long> releasedStartChildTimeSkippingLocks = ConcurrentHashMap.newKeySet();

  /**
   * True while a {@code scheduleWorkflowTask} time-skipping lock is outstanding for this execution.
   * Cleared on complete/fail/timeout unlock or terminal compensation.
   */
  private boolean workflowTaskTimeSkippingLocked;

  private final Map<Long, StateMachine<ChildWorkflowData>> childWorkflows = new HashMap<>();
  private final Map<Long, StateMachine<NexusOperationData>> nexusOperations = new HashMap<>();
  // Tracks cancelRequestedEventId by scheduledEventId, persists after operation removal.
  private final Map<Long, Long> nexusCancelRequestedEventIds = new HashMap<>();
  private final Map<String, StateMachine<TimerData>> timers = new HashMap<>();
  private final Map<String, StateMachine<SignalExternalData>> externalSignals = new HashMap<>();
  private final Map<String, StateMachine<CancelExternalData>> externalCancellations =
      new HashMap<>();
  private final Map<String, StateMachine<UpdateWorkflowExecutionData>> updates = new HashMap<>();
  private final StateMachine<WorkflowData> workflow;

  /** A single workflow task state machine is used for the whole workflow lifecycle. */
  private final StateMachine<WorkflowTaskData> workflowTaskStateMachine;

  private final Map<String, CompletableFuture<QueryWorkflowResponse>> queries =
      new ConcurrentHashMap<>();
  public StickyExecutionAttributes stickyExecutionAttributes;
  private Map<String, Payload> currentMemo;
  private final Map<String, RequestIdInfo> requestIdInfos = new HashMap<>();
  private final List<Callback> completionCallbacks = new ArrayList<>();

  /**
   * @param retryState present if workflow is a retry
   * @param parentChildInitiatedEventId id of the child initiated event in the parent history
   */
  TestWorkflowMutableStateImpl(
      StartWorkflowExecutionRequest startRequest,
      String firstExecutionRunId,
      String runId,
      Optional<TestServiceRetryState> retryState,
      Duration backoffStartInterval,
      Payloads lastCompletionResult,
      Optional<Failure> lastFailure,
      Optional<TestWorkflowMutableState> parent,
      OptionalLong parentChildInitiatedEventId,
      Optional<String> continuedExecutionRunId,
      TestWorkflowService service,
      TestWorkflowStore store,
      TestVisibilityStore visibilityStore,
      TestNexusEndpointStore nexusEndpointStore,
      SelfAdvancingTimer selfAdvancingTimer) {
    this.store = store;
    this.visibilityStore = visibilityStore;
    this.nexusEndpointStore = nexusEndpointStore;
    this.service = service;
    this.commandVerifier = new CommandVerifier(visibilityStore, nexusEndpointStore);
    startRequest = overrideStartWorkflowExecutionRequest(startRequest);
    this.startRequest = startRequest;
    this.executionId =
        new ExecutionId(startRequest.getNamespace(), startRequest.getWorkflowId(), runId);
    this.parent = parent;
    this.parentChildInitiatedEventId = parentChildInitiatedEventId;
    this.timerService = selfAdvancingTimer;
    this.clock = selfAdvancingTimer.getClock();
    WorkflowData data =
        new WorkflowData(
            retryState,
            ProtobufTimeUtils.toProtoDuration(backoffStartInterval),
            startRequest.getCronSchedule(),
            lastCompletionResult,
            lastFailure,
            firstExecutionRunId,
            runId, // Test service doesn't support reset. Thus, originalRunId is always the same as
            // runId.
            continuedExecutionRunId);
    this.workflow = StateMachines.newWorkflowStateMachine(data);
    this.workflowTaskStateMachine = StateMachines.newWorkflowTaskStateMachine(store, startRequest);
    this.currentMemo = new HashMap(startRequest.getMemo().getFieldsMap());
    this.completionCallbacks.addAll(startRequest.getCompletionCallbacksList());
  }

  /** Based on overrideStartWorkflowExecutionRequest from historyEngine.go */
  private StartWorkflowExecutionRequest overrideStartWorkflowExecutionRequest(
      StartWorkflowExecutionRequest r) {
    StartWorkflowExecutionRequest.Builder request =
        validateStartWorkflowExecutionRequest(r.toBuilder());
    long executionTimeoutMillis = Durations.toMillis(request.getWorkflowExecutionTimeout());
    if (executionTimeoutMillis == 0) {
      executionTimeoutMillis = DEFAULT_WORKFLOW_EXECUTION_TIMEOUT_MILLISECONDS;
    }
    executionTimeoutMillis =
        Math.min(executionTimeoutMillis, DEFAULT_WORKFLOW_EXECUTION_TIMEOUT_MILLISECONDS);
    if (executionTimeoutMillis != Durations.toMillis(request.getWorkflowExecutionTimeout())) {
      request.setWorkflowExecutionTimeout(Durations.fromMillis(executionTimeoutMillis));
    }

    long runTimeoutMillis = Durations.toMillis(request.getWorkflowRunTimeout());
    if (runTimeoutMillis == 0) {
      runTimeoutMillis = DEFAULT_WORKFLOW_EXECUTION_TIMEOUT_MILLISECONDS;
    }
    runTimeoutMillis = Math.min(runTimeoutMillis, DEFAULT_WORKFLOW_EXECUTION_TIMEOUT_MILLISECONDS);
    runTimeoutMillis = Math.min(runTimeoutMillis, executionTimeoutMillis);
    if (runTimeoutMillis != Durations.toMillis(request.getWorkflowRunTimeout())) {
      request.setWorkflowRunTimeout(Durations.fromMillis(runTimeoutMillis));
    }

    long taskTimeoutMillis = Durations.toMillis(request.getWorkflowTaskTimeout());
    if (taskTimeoutMillis == 0) {
      taskTimeoutMillis = DEFAULT_WORKFLOW_TASK_TIMEOUT_MILLISECONDS;
    }
    taskTimeoutMillis = Math.min(taskTimeoutMillis, MAX_WORKFLOW_TASK_TIMEOUT_MILLISECONDS);
    taskTimeoutMillis = Math.min(taskTimeoutMillis, runTimeoutMillis);

    if (taskTimeoutMillis != Durations.toMillis(request.getWorkflowTaskTimeout())) {
      request.setWorkflowTaskTimeout(Durations.fromMillis(taskTimeoutMillis));
    }

    return request.build();
  }

  /** Based on validateStartWorkflowExecutionRequest from historyEngine.go */
  private StartWorkflowExecutionRequest.Builder validateStartWorkflowExecutionRequest(
      StartWorkflowExecutionRequest.Builder request) {

    if (request.getRequestId().isEmpty()) {
      throw Status.INVALID_ARGUMENT.withDescription("Missing request ID.").asRuntimeException();
    }
    if (Durations.toMillis(request.getWorkflowExecutionTimeout()) < 0) {
      throw Status.INVALID_ARGUMENT
          .withDescription("Invalid WorkflowExecutionTimeoutSeconds.")
          .asRuntimeException();
    }
    if (Durations.toMillis(request.getWorkflowRunTimeout()) < 0) {
      throw Status.INVALID_ARGUMENT
          .withDescription("Invalid WorkflowRunTimeoutSeconds.")
          .asRuntimeException();
    }
    if (Durations.toMillis(request.getWorkflowTaskTimeout()) < 0) {
      throw Status.INVALID_ARGUMENT
          .withDescription("Invalid WorkflowTaskTimeoutSeconds.")
          .asRuntimeException();
    }
    if (!request.hasTaskQueue() || request.getTaskQueue().getName().isEmpty()) {
      throw Status.INVALID_ARGUMENT.withDescription("Missing TaskQueue.").asRuntimeException();
    }
    if (!request.hasWorkflowType() || request.getWorkflowType().getName().isEmpty()) {
      throw Status.INVALID_ARGUMENT.withDescription("Missing WorkflowType.").asRuntimeException();
    }
    if (request.hasRetryPolicy()) {
      request.setRetryPolicy(validateAndOverrideRetryPolicy(request.getRetryPolicy()));
    }

    validateLinks(request.getLinksList());

    return request;
  }

  private void validateLinks(List<Link> links) {
    if (links == null || links.isEmpty()) {
      return;
    }

    if (links.size() > 10) {
      throw Status.INVALID_ARGUMENT
          .withDescription(
              String.format(
                  "cannot attach more than %d links per request, got %d", 10, links.size()))
          .asRuntimeException();
    }

    for (Link l : links) {
      if (l.getSerializedSize() > 4000) {
        throw Status.INVALID_ARGUMENT
            .withDescription(
                String.format(
                    "link exceeds allowed size of %d, got %d", 4000, l.getSerializedSize()))
            .asRuntimeException();
      }

      if (l.getVariantCase() == Link.VariantCase.WORKFLOW_EVENT) {
        if (l.getWorkflowEvent().getNamespace().isEmpty()) {
          throw Status.INVALID_ARGUMENT
              .withDescription("workflow event link must not have an empty namespace field")
              .asRuntimeException();
        }
        if (l.getWorkflowEvent().getWorkflowId().isEmpty()) {
          throw Status.INVALID_ARGUMENT
              .withDescription("workflow event link must not have an empty workflow ID field")
              .asRuntimeException();
        }
        if (l.getWorkflowEvent().getRunId().isEmpty()) {
          throw Status.INVALID_ARGUMENT
              .withDescription("workflow event link must not have an empty run ID field")
              .asRuntimeException();
        }
        if (l.getWorkflowEvent().getEventRef().getEventType() == EVENT_TYPE_UNSPECIFIED
            && l.getWorkflowEvent().getEventRef().getEventId() != 0) {
          throw Status.INVALID_ARGUMENT
              .withDescription(
                  "workflow event link ref cannot have an unspecified event type and a non-zero event ID")
              .asRuntimeException();
        }
      } else {
        throw Status.INVALID_ARGUMENT
            .withDescription("unsupported link variant")
            .asRuntimeException();
      }
    }
  }

  private void update(UpdateProcedure updater) {
    StackTraceElement[] stackTraceElements = Thread.currentThread().getStackTrace();
    update(false, updater, stackTraceElements[2].getMethodName());
  }

  private void completeWorkflowTaskUpdate(
      UpdateProcedure updater, StickyExecutionAttributes attributes) {
    StackTraceElement[] stackTraceElements = Thread.currentThread().getStackTrace();
    lock.lock();
    try {
      stickyExecutionAttributes = attributes;
      update(true, updater, stackTraceElements[2].getMethodName());
    } catch (RuntimeException e) {
      stickyExecutionAttributes = null;
      throw e;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Releases a notify-parent time-skipping lock when the parent update cannot run because the
   * parent is already closed (for example after {@code ParentClosePolicy.ABANDON}).
   *
   * <p>The matching unlock is normally committed by the parent update. That path is unreachable
   * after the parent is terminal, so compensate here. Success and {@code NOT_FOUND} are mutually
   * exclusive for a single notification. Guard against unbalanced unlock if compensation races.
   */
  private void unlockTimeSkippingIfParentAlreadyClosed(
      StatusRuntimeException e, String lockCaller, String errorMessage) {
    if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
      try {
        timerService.unlockTimeSkipping(lockCaller);
      } catch (IllegalStateException unbalanced) {
        log.warn(
            "Ignoring unbalanced notify-parent time-skipping unlock for caller {}", lockCaller);
      }
      return;
    }
    log.error(errorMessage, e);
  }

  private void markScheduleActivityTimeSkippingLockReleased(long scheduledEventId) {
    releasedScheduleActivityTimeSkippingLocks.add(scheduledEventId);
  }

  /**
   * Releases {@code processScheduleActivityTask} locks for activities that are still {@code
   * INITIATED} when the workflow becomes terminal.
   *
   * <p>ScheduleActivity + ContinueAsNew (or Complete) in the same workflow task leaves the activity
   * task queued against a closed run. {@code startActivityTask} then fails with {@code NOT_FOUND}
   * and skips the task, so the normal complete/fail unlock never runs. Activity timeouts also
   * cannot fire while the schedule lock holds time skipping at 1× — a permanent deadlock. Started
   * activities keep their lock until completion compensation.
   */
  private void releaseInitiatedActivityTimeSkippingLocks(RequestContext ctx) {
    for (Map.Entry<Long, StateMachine<ActivityTaskData>> entry : activities.entrySet()) {
      if (entry.getValue().getState() != State.INITIATED) {
        continue;
      }
      long scheduledEventId = entry.getKey();
      if (releasedScheduleActivityTimeSkippingLocks.add(scheduledEventId)) {
        ctx.unlockTimer("processScheduleActivityTask");
      }
      // Retry lock is taken directly on the timer service, not via ctx.lockTimer.
      releaseActivityRetryTimeSkippingLockOnce(scheduledEventId, "activityRetryTimer");
    }
  }

  /**
   * Releases {@code processSignalExternalWorkflowExecution} locks still {@code INITIATED} when the
   * caller becomes terminal. Complete/fail of the signal is a later update that cannot commit an
   * unlock after {@code NOT_FOUND}.
   */
  private void releaseInitiatedSignalExternalTimeSkippingLocks(RequestContext ctx) {
    for (Map.Entry<String, StateMachine<SignalExternalData>> entry : externalSignals.entrySet()) {
      if (entry.getValue().getState() != State.INITIATED) {
        continue;
      }
      if (!releasedSignalExternalTimeSkippingLocks.add(entry.getKey())) {
        continue;
      }
      ctx.unlockTimer("processSignalExternalWorkflowExecution");
    }
  }

  /**
   * Releases the {@code processScheduleActivityTask} lock for {@code scheduledEventId} at most once
   * across completion and timeout races.
   *
   * @return true if this call performed the unlock
   */
  private boolean releaseScheduleActivityTimeSkippingLockOnce(
      long scheduledEventId, String caller) {
    if (!releasedScheduleActivityTimeSkippingLocks.add(scheduledEventId)) {
      return false;
    }
    try {
      timerService.unlockTimeSkipping(caller);
      return true;
    } catch (IllegalStateException unbalanced) {
      log.warn(
          "Ignoring unbalanced schedule-activity time-skipping unlock for scheduledEventId={};"
              + " caller={}",
          scheduledEventId,
          caller);
      return false;
    }
  }

  /**
   * Releases the replacement {@code activityRetryTimer} lock at most once. No-op if that lock was
   * never taken or was already released by a committed {@code ctx.unlockTimer}.
   */
  private boolean releaseActivityRetryTimeSkippingLockOnce(long scheduledEventId, String caller) {
    if (!heldActivityRetryTimeSkippingLocks.remove(scheduledEventId)) {
      return false;
    }
    try {
      timerService.unlockTimeSkipping(caller);
      return true;
    } catch (IllegalStateException unbalanced) {
      log.warn(
          "Ignoring unbalanced activity-retry time-skipping unlock for scheduledEventId={};"
              + " caller={}",
          scheduledEventId,
          caller);
      return false;
    }
  }

  private void markActivityRetryTimeSkippingLockReleased(long scheduledEventId) {
    heldActivityRetryTimeSkippingLocks.remove(scheduledEventId);
  }

  /**
   * Releases the {@code processScheduleActivityTask} time-skipping lock when an activity completion
   * reaches a workflow that is already closed.
   *
   * <p>The matching unlock is normally queued inside the activity completion update. Terminal
   * workflows reject that update before the unlock is committed. Multiple timeout callbacks may
   * also observe the same closed workflow; unlock at most once per scheduled activity.
   */
  private void unlockScheduleActivityTimerIfWorkflowAlreadyClosed(
      StatusRuntimeException e, long scheduledEventId) {
    if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
      return;
    }
    // Terminal workflows reject the update before unlock commits. An open workflow can still
    // lose the unlock when a buffered WFT drops timerLocks after the activity was already
    // removed from the pending map.
    if (isTerminalState() || !activities.containsKey(scheduledEventId)) {
      releaseScheduleActivityTimeSkippingLockOnce(scheduledEventId, "processScheduleActivityTask");
      releaseActivityRetryTimeSkippingLockOnce(scheduledEventId, "activityRetryTimer");
    }
  }

  private void unlockScheduleActivityTimerIfWorkflowAlreadyClosedByActivityId(
      StatusRuntimeException e, String activityId) {
    if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
      return;
    }
    lock.lock();
    try {
      Long scheduledEventId = activityById.get(activityId);
      if (scheduledEventId == null) {
        return;
      }
      if (!isTerminalState() && activities.containsKey(scheduledEventId)) {
        return;
      }
      releaseScheduleActivityTimeSkippingLockOnce(scheduledEventId, "processScheduleActivityTask");
      releaseActivityRetryTimeSkippingLockOnce(scheduledEventId, "activityRetryTimer");
    } finally {
      lock.unlock();
    }
  }

  private void updateUnlockingScheduleActivityTimerOnClosedWorkflow(
      long scheduledEventId, UpdateProcedure updater) {
    try {
      update(updater);
    } catch (StatusRuntimeException e) {
      unlockScheduleActivityTimerIfWorkflowAlreadyClosed(e, scheduledEventId);
      throw e;
    }
  }

  private void updateUnlockingScheduleActivityTimerOnClosedWorkflowByActivityId(
      String activityId, UpdateProcedure updater) {
    try {
      update(updater);
    } catch (StatusRuntimeException e) {
      unlockScheduleActivityTimerIfWorkflowAlreadyClosedByActivityId(e, activityId);
      throw e;
    }
  }

  private boolean releaseStartChildTimeSkippingLockOnce(long initiatedEventId, String caller) {
    if (!releasedStartChildTimeSkippingLocks.add(initiatedEventId)) {
      return false;
    }
    try {
      timerService.unlockTimeSkipping(caller);
      return true;
    } catch (IllegalStateException unbalanced) {
      log.warn(
          "Ignoring unbalanced start-child time-skipping unlock for initiatedEventId={}; caller={}",
          initiatedEventId,
          caller);
      return false;
    }
  }

  private void markStartChildTimeSkippingLockReleased(long initiatedEventId) {
    releasedStartChildTimeSkippingLocks.add(initiatedEventId);
  }

  private void unlockStartChildTimerIfWorkflowAlreadyClosed(
      StatusRuntimeException e, long initiatedEventId) {
    if (e.getStatus().getCode() == Status.Code.NOT_FOUND && isTerminalState()) {
      releaseStartChildTimeSkippingLockOnce(initiatedEventId, "processStartChildWorkflow");
    }
  }

  @Override
  public void releaseStartChildTimeSkippingLock(long initiatedEventId) {
    releaseStartChildTimeSkippingLockOnce(initiatedEventId, "processStartChildWorkflow");
  }

  private void releaseWorkflowTaskTimeSkippingLockIfHeld(String caller) {
    lock.lock();
    try {
      if (!workflowTaskTimeSkippingLocked) {
        return;
      }
      workflowTaskTimeSkippingLocked = false;
      try {
        timerService.unlockTimeSkipping(caller);
      } catch (IllegalStateException unbalanced) {
        log.warn("Ignoring unbalanced workflow-task time-skipping unlock; caller={}", caller);
      }
    } finally {
      lock.unlock();
    }
  }

  private boolean releaseSignalExternalTimeSkippingLockOnce(String signalId, String caller) {
    if (!releasedSignalExternalTimeSkippingLocks.add(signalId)) {
      return false;
    }
    try {
      timerService.unlockTimeSkipping(caller);
      return true;
    } catch (IllegalStateException unbalanced) {
      log.warn(
          "Ignoring unbalanced signal-external time-skipping unlock for signalId={}; caller={}",
          signalId,
          caller);
      return false;
    }
  }

  private void markSignalExternalTimeSkippingLockReleased(String signalId) {
    releasedSignalExternalTimeSkippingLocks.add(signalId);
  }

  private void unlockSignalExternalTimerIfWorkflowAlreadyClosed(
      StatusRuntimeException e, String signalId) {
    if (e.getStatus().getCode() == Status.Code.NOT_FOUND && isTerminalState()) {
      releaseSignalExternalTimeSkippingLockOnce(signalId, "processSignalExternalWorkflowExecution");
    }
  }

  /**
   * Runs a parent-side child update and ensures {@code processStartChildWorkflow} is released if
   * the parent is already closed. Safe for Started, fail-start, and terminal child callbacks: the
   * once-set prevents double-unlock when Started already released the lock.
   */
  private void updateUnlockingStartChildTimerOnClosedWorkflow(
      long initiatedEventId, UpdateProcedure updater) {
    try {
      update(updater);
      markStartChildTimeSkippingLockReleased(initiatedEventId);
    } catch (StatusRuntimeException e) {
      unlockStartChildTimerIfWorkflowAlreadyClosed(e, initiatedEventId);
      throw e;
    }
  }

  private void update(boolean completeWorkflowTaskUpdate, UpdateProcedure updater, String caller) {
    String callerInfo = "Command Update from " + caller;
    lock.lock();
    LockHandle lockHandle = timerService.lockTimeSkipping(callerInfo);
    try {
      if (isTerminalState()) {
        throw Status.NOT_FOUND.withDescription("Completed workflow").asRuntimeException();
      }
      boolean concurrentWorkflowTask =
          !completeWorkflowTaskUpdate
              && (workflowTaskStateMachine.getState() == StateMachines.State.STARTED);

      RequestContext ctx = new RequestContext(clock, this, nextEventId);
      updater.apply(ctx);

      if (StateUtils.isWorkflowExecutionForcefullyCompleted(workflow.getState())) {
        // if we completed the workflow "externally", not through the result of workflow task
        // (timed out or got a termination request) -
        // we don't buffer the events and don't wait till the finish of the workflow task
        // in-progress even if there is one,
        // but instead we apply them to the history immediately.
        nextEventId = ctx.commitChanges(store);
      } else if (concurrentWorkflowTask) {
        // if there is a concurrent workflow task in progress and the workflow wasn't terminated and
        // considered timed out,
        // we buffer the events and wait till the finish of the workflow task
        workflowTaskStateMachine.getData().bufferedEvents.add(ctx);
        try {
          ctx.fireCallbacks(0);
        } finally {
          store.applyTimersAndLocks(ctx);
        }
      } else {
        // if there is no concurrent workflow task in progress - apply events to the history
        nextEventId = ctx.commitChanges(store);
      }

      if (ctx.getException() != null) {
        throw ctx.getException();
      }
    } catch (StatusRuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw Status.INTERNAL.withCause(e).withDescription(e.getMessage()).asRuntimeException();
    } finally {
      lockHandle.unlock();
      lock.unlock();
    }
  }

  @Override
  public ExecutionId getExecutionId() {
    return executionId;
  }

  @Override
  public String getFirstExecutionRunId() {
    return workflow.getData().firstExecutionRunId;
  }

  @Override
  public WorkflowExecutionStatus getWorkflowExecutionStatus() {
    switch (workflow.getState()) {
      case NONE:
      case INITIATED:
      case STARTED:
      case CANCELLATION_REQUESTED:
        return WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING;
      case FAILED:
        return WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED;
      case TIMED_OUT:
        return WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT;
      case CANCELED:
        return WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED;
      case COMPLETED:
        return WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED;
      case CONTINUED_AS_NEW:
        return WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW;
      case TERMINATED:
        return WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED;
    }
    throw new IllegalStateException("unreachable");
  }

  @Override
  public StartWorkflowExecutionRequest getStartRequest() {
    return startRequest;
  }

  @Override
  public StickyExecutionAttributes getStickyExecutionAttributes() {
    return stickyExecutionAttributes;
  }

  @Override
  public Optional<TestWorkflowMutableState> getParent() {
    return parent;
  }

  @Override
  public TestWorkflowMutableState getRoot() {
    // The root workflow execution is defined as follows:
    // 1. A workflow without parent workflow is its own root workflow.
    // 2. A workflow that has a parent workflow has the same root workflow as its parent workflow.
    return parent.isPresent() ? parent.get().getRoot() : this;
  }

  @Override
  public void startWorkflowTask(
      PollWorkflowTaskQueueResponse.Builder task, PollWorkflowTaskQueueRequest pollRequest) {
    if (!task.hasQuery()) {
      update(
          ctx -> {
            WorkflowTaskData data = workflowTaskStateMachine.getData();
            long scheduledEventId = data.scheduledEventId;
            workflowTaskStateMachine.action(StateMachines.Action.START, ctx, pollRequest, 0);
            task.setStartedTime(ctx.currentTime());
            ctx.addTimer(
                ProtobufTimeUtils.toJavaDuration(startRequest.getWorkflowTaskTimeout()),
                () -> timeoutWorkflowTask(scheduledEventId),
                "WorkflowTask StartToCloseTimeout");
          });
    }
  }

  @Override
  public void completeWorkflowTask(
      int historySizeFromToken, RespondWorkflowTaskCompletedRequest request) {
    List<Command> commands = request.getCommandsList();
    List<Message> messages = new ArrayList<>(request.getMessagesList());

    completeWorkflowTaskUpdate(
        ctx -> {
          if (ctx.getInitialEventId() != historySizeFromToken + 1) {
            throw Status.NOT_FOUND
                .withDescription(
                    "Expired workflow task: expectedHistorySize="
                        + historySizeFromToken
                        + ","
                        + " actualHistorySize="
                        + ctx.getInitialEventId())
                .asRuntimeException();
          }

          // Workflow completion Command has to be the last in the Workflow Task completion request
          int indexOfCompletionEvent =
              IntStream.range(0, commands.size())
                  .filter(
                      index ->
                          WorkflowExecutionUtils.isWorkflowExecutionCompleteCommand(
                              commands.get(index)))
                  .findFirst()
                  .orElse(-1);
          if (indexOfCompletionEvent >= 0 && indexOfCompletionEvent < commands.size() - 1) {
            throw Status.INVALID_ARGUMENT
                .withDescription(
                    "invalid command sequence: "
                        + commands.stream()
                            .map(Command::getCommandType)
                            .map(ProtoEnumNameUtils::uniqueToSimplifiedName)
                            .collect(Collectors.toList())
                        + ", command "
                        + ProtoEnumNameUtils.uniqueToSimplifiedName(
                            commands.get(indexOfCompletionEvent).getCommandType())
                        + " must be the last command.")
                .asRuntimeException();
          }

          if (unhandledCommand(request) || unhandledMessages(request)) {
            // Fail the workflow task if there are new events or messages and a command tries to
            // complete the workflow. Record the failure in history, then throw an error to the
            // caller (matching real server behavior).
            failWorkflowTaskWithAReason(
                WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND,
                null,
                ctx,
                request,
                false);
            ctx.setExceptionIfEmpty(
                Status.INVALID_ARGUMENT.withDescription("UnhandledCommand").asRuntimeException());
            return;
          }

          CommandVerifier.InvalidCommandResult invalidCommandResult =
              findInvalidCommand(ctx, commands);
          if (invalidCommandResult != null) {
            failWorkflowTaskWithAReason(
                invalidCommandResult.getWorkflowTaskFailedCause(),
                invalidCommandResult.getEventAttributesFailure(),
                ctx,
                request,
                true);
            ctx.setExceptionIfEmpty(invalidCommandResult.getClientException());
            return;
          }

          long workflowTaskCompletedId = ctx.getNextEventId() - 1;
          try {
            applyWorkflowTaskCompletion(ctx, request, commands, messages, workflowTaskCompletedId);
            workflowTaskStateMachine.getData().updateRequest.clear();

            boolean hadBufferedEvents = mergeBufferedEvents(ctx);
            WorkflowTaskData data = this.workflowTaskStateMachine.getData();

            boolean completed =
                workflow.getState() == StateMachines.State.COMPLETED
                    || workflow.getState() == StateMachines.State.FAILED
                    || workflow.getState() == StateMachines.State.CANCELED;
            if (!completed
                && ((ctx.isNeedWorkflowTask() || hadBufferedEvents)
                    || !workflowTaskStateMachine.getData().updateRequestBuffer.isEmpty()
                    || request.getForceCreateNewWorkflowTask())) {
              scheduleWorkflowTask(ctx);
            }
            // Continue-as-new is terminal but not in the completed set above. Never-started
            // activities scheduled in this same task would otherwise leak their schedule lock.
            if (isTerminalState()) {
              releaseInitiatedActivityTimeSkippingLocks(ctx);
              releaseInitiatedSignalExternalTimeSkippingLocks(ctx);
            }

            workflowTaskStateMachine.getData().bufferedEvents.clear();
            Map<String, ConsistentQuery> queries = data.consistentQueryRequests;
            Map<String, WorkflowQueryResult> queryResultsMap = request.getQueryResultsMap();
            for (Map.Entry<String, WorkflowQueryResult> resultEntry : queryResultsMap.entrySet()) {
              String key = resultEntry.getKey();
              ConsistentQuery query = queries.remove(key);
              if (query != null) {
                WorkflowQueryResult result = resultEntry.getValue();
                switch (result.getResultType()) {
                  case QUERY_RESULT_TYPE_ANSWERED:
                    QueryWorkflowResponse response =
                        QueryWorkflowResponse.newBuilder()
                            .setQueryResult(result.getAnswer())
                            .build();
                    query.getResult().complete(response);
                    break;
                  case QUERY_RESULT_TYPE_FAILED:
                    query
                        .getResult()
                        .completeExceptionally(
                            StatusUtils.newException(
                                Status.INTERNAL.withDescription(result.getErrorMessage()),
                                QueryFailedFailure.getDefaultInstance(),
                                QueryFailedFailure.getDescriptor()));
                    break;
                  case UNRECOGNIZED:
                    throw Status.INVALID_ARGUMENT
                        .withDescription(
                            "UNRECOGNIZED query result type for =" + resultEntry.getKey())
                        .asRuntimeException();
                }
              }
            }
            ctx.onCommit(
                (historySize -> {
                  if (workflowTaskStateMachine.getState() == State.INITIATED) {
                    for (ConsistentQuery query : data.queryBuffer.values()) {
                      workflowTaskStateMachine.action(Action.QUERY, ctx, query, NO_EVENT_ID);
                    }
                  } else {
                    for (ConsistentQuery consistent : data.queryBuffer.values()) {
                      QueryId queryId = new QueryId(executionId, consistent.getKey());
                      PollWorkflowTaskQueueResponse.Builder task =
                          PollWorkflowTaskQueueResponse.newBuilder()
                              .setTaskToken(queryId.toBytes())
                              .setWorkflowExecution(executionId.getExecution())
                              .setWorkflowType(startRequest.getWorkflowType())
                              .setQuery(consistent.getRequest().getQuery())
                              .setWorkflowExecutionTaskQueue(startRequest.getTaskQueue());
                      TestWorkflowStore.TaskQueueId taskQueueId =
                          new TestWorkflowStore.TaskQueueId(
                              consistent.getRequest().getNamespace(),
                              stickyExecutionAttributes == null
                                  ? startRequest.getTaskQueue().getName()
                                  : stickyExecutionAttributes.getWorkerTaskQueue().getName());
                      store.sendQueryTask(
                          executionId, taskQueueId, task, getStartRequest().getPriority());
                      this.queries.put(queryId.getQueryId(), consistent.getResult());
                    }
                  }
                  data.queryBuffer.clear();
                }));
          } finally {
            ctx.unlockTimer("completeWorkflowTask");
            syncWorkflowTaskTimeSkippingLockedFlag();
          }
        },
        request.hasStickyAttributes() ? request.getStickyAttributes() : null);
  }

  @Override
  public void applyOnConflictOptions(@Nonnull StartWorkflowExecutionRequest request) {
    update(
        ctx -> {
          io.temporal.api.workflow.v1.OnConflictOptions options = request.getOnConflictOptions();
          String requestId = null;
          List<Callback> completionCallbacks = null;
          List<Link> links = null;

          if (options.getAttachRequestId()) {
            requestId = request.getRequestId();
          }
          if (options.getAttachCompletionCallbacks()) {
            completionCallbacks = request.getCompletionCallbacksList();
          }
          if (options.getAttachLinks()) {
            links = request.getLinksList();
          }

          addWorkflowExecutionOptionsUpdatedEvent(ctx, requestId, completionCallbacks, links);
        });
  }

  /**
   * Returns the first command that the real server would answer with a recorded {@code
   * WorkflowTaskFailed}, checked before anything moves so the refusal costs nothing. Cancel
   * commands are judged against the commands before them in the same completion and against events
   * still buffered behind this workflow task.
   */
  @Nullable
  private CommandVerifier.InvalidCommandResult findInvalidCommand(
      RequestContext ctx, List<Command> commands) {
    for (Command command : commands) {
      CommandVerifier.InvalidCommandResult invalidCommandResult =
          commandVerifier.verifyCommand(ctx, command);
      if (invalidCommandResult != null) {
        return invalidCommandResult;
      }
    }
    return findUnresolvableCancelCommand(commands);
  }

  /**
   * A cancel is resolvable when its target is still open, or when the target already finished while
   * this workflow task was running and its finish event is buffered. The real server accepts the
   * second case too: for a timer it drops the buffered {@code TimerFired} and records {@code
   * TimerCanceled}; for an activity it records {@code ActivityTaskCancelRequested} ahead of the
   * buffered finish. Anything else fails the workflow task with the matching {@code BAD_*} cause.
   */
  @Nullable
  private CommandVerifier.InvalidCommandResult findUnresolvableCancelCommand(
      List<Command> commands) {
    Set<String> openTimerIds = new HashSet<>(timers.keySet());
    Set<String> canceledBufferedTimerFires = new HashSet<>();
    Set<Long> cancelRequestedActivities = new HashSet<>();
    for (Command command : commands) {
      switch (command.getCommandType()) {
        case COMMAND_TYPE_START_TIMER:
          openTimerIds.add(command.getStartTimerCommandAttributes().getTimerId());
          break;
        case COMMAND_TYPE_CANCEL_TIMER:
          {
            String timerId = command.getCancelTimerCommandAttributes().getTimerId();
            boolean resolvable =
                openTimerIds.remove(timerId)
                    || (findBufferedTimerFired(timerId) != null
                        && canceledBufferedTimerFires.add(timerId));
            if (!resolvable) {
              return invalidCancelCommand(
                  WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_BAD_CANCEL_TIMER_ATTRIBUTES,
                  "unknown timer id " + timerId);
            }
            break;
          }
        case COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK:
          {
            long scheduledEventId =
                command.getRequestCancelActivityTaskCommandAttributes().getScheduledEventId();
            StateMachine<ActivityTaskData> activity = activities.get(scheduledEventId);
            boolean resolvable =
                cancelRequestedActivities.add(scheduledEventId)
                    && (activity != null
                        ? activity.getState() != State.CANCELLATION_REQUESTED
                        : hasBufferedActivityFinish(scheduledEventId));
            if (!resolvable) {
              return invalidCancelCommand(
                  WorkflowTaskFailedCause
                      .WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_ACTIVITY_ATTRIBUTES,
                  "unknown or already cancel-requested activity scheduledEventId="
                      + scheduledEventId);
            }
            break;
          }
        default:
          break;
      }
    }
    return null;
  }

  private static CommandVerifier.InvalidCommandResult invalidCancelCommand(
      WorkflowTaskFailedCause cause, String detail) {
    String message = ProtoEnumNameUtils.uniqueToSimplifiedName(cause) + ": " + detail;
    return new CommandVerifier.InvalidCommandResult(
        cause,
        new ServerFailure(message, true),
        Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException());
  }

  @Nullable
  private HistoryEvent findBufferedTimerFired(String timerId) {
    for (RequestContext buffered : workflowTaskStateMachine.getData().bufferedEvents) {
      for (HistoryEvent event : buffered.getEvents()) {
        if (event.getEventType() == EVENT_TYPE_TIMER_FIRED
            && event.getTimerFiredEventAttributes().getTimerId().equals(timerId)) {
          return event;
        }
      }
    }
    return null;
  }

  private boolean hasBufferedActivityFinish(long scheduledEventId) {
    for (RequestContext buffered : workflowTaskStateMachine.getData().bufferedEvents) {
      for (HistoryEvent event : buffered.getEvents()) {
        if (activityFinishScheduledEventId(event) == scheduledEventId) {
          return true;
        }
      }
    }
    return false;
  }

  private static long activityFinishScheduledEventId(HistoryEvent event) {
    switch (event.getEventType()) {
      case EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
        return event.getActivityTaskCompletedEventAttributes().getScheduledEventId();
      case EVENT_TYPE_ACTIVITY_TASK_FAILED:
        return event.getActivityTaskFailedEventAttributes().getScheduledEventId();
      case EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
        return event.getActivityTaskTimedOutEventAttributes().getScheduledEventId();
      case EVENT_TYPE_ACTIVITY_TASK_CANCELED:
        return event.getActivityTaskCanceledEventAttributes().getScheduledEventId();
      default:
        return NO_EVENT_ID;
    }
  }

  /**
   * Completes the workflow task and applies its commands. Anything refused here is refused before
   * commit, so the events, timers and locks of this request are discarded with its context, but the
   * in-memory state machines have already moved. Roll them back so the task stays {@code STARTED}:
   * its start-to-close timeout then redelivers it and releases the {@code scheduleWorkflowTask}
   * time-skipping lock. Without this the task sits at {@code NONE} with no timeout, no redelivery
   * and the lock held forever.
   */
  private void applyWorkflowTaskCompletion(
      RequestContext ctx,
      RespondWorkflowTaskCompletedRequest request,
      List<Command> commands,
      List<Message> messages,
      long workflowTaskCompletedId) {
    CompletionRollback rollback = new CompletionRollback();
    try {
      workflowTaskStateMachine.action(StateMachines.Action.COMPLETE, ctx, request, 0);
      for (Command command : commands) {
        processCommand(ctx, command, messages, request.getIdentity(), workflowTaskCompletedId);
      }
      // Any messages not processed in processCommand need to be handled after all commands
      for (Message message : messages) {
        processMessage(ctx, message, request.getIdentity(), workflowTaskCompletedId);
      }
    } catch (RuntimeException e) {
      rollback.restore();
      throw e;
    }
  }

  /**
   * Snapshot of the in-memory state a workflow task completion moves before commit: the workflow
   * task, timer and activity state machines and the maps that index them. Children, external
   * signals and cancellations, Nexus operations and updates are not covered; {@link
   * #findInvalidCommand} keeps the cancel commands, the known way to be refused on a racing peer,
   * from reaching this point.
   */
  private final class CompletionRollback {
    private final State workflowTaskState = workflowTaskStateMachine.getState();
    private final Map<String, StateMachine<TimerData>> timersSnapshot = new HashMap<>(timers);
    private final Map<StateMachine<TimerData>, State> timerStates = new HashMap<>();
    private final Map<Long, StateMachine<ActivityTaskData>> activitiesSnapshot =
        new HashMap<>(activities);
    private final Map<StateMachine<ActivityTaskData>, State> activityStates = new HashMap<>();
    private final Map<String, Long> activityByIdSnapshot = new HashMap<>(activityById);

    CompletionRollback() {
      timers.values().forEach(timer -> timerStates.put(timer, timer.getState()));
      activities.values().forEach(activity -> activityStates.put(activity, activity.getState()));
    }

    void restore() {
      workflowTaskStateMachine.rollbackTo(workflowTaskState);
      timerStates.forEach(StateMachine::rollbackTo);
      activityStates.forEach(StateMachine::rollbackTo);
      timers.clear();
      timers.putAll(timersSnapshot);
      activities.clear();
      activities.putAll(activitiesSnapshot);
      activityById.clear();
      activityById.putAll(activityByIdSnapshot);
    }
  }

  private void failWorkflowTaskWithAReason(
      WorkflowTaskFailedCause failedCause,
      ServerFailure eventAttributesFailure,
      RequestContext ctx,
      RespondWorkflowTaskCompletedRequest request,
      boolean timeoutWorkflowTaskIfRecurringFailure) {
    RespondWorkflowTaskFailedRequest.Builder failedRequestBuilder =
        RespondWorkflowTaskFailedRequest.newBuilder()
            .setCause(failedCause)
            .setIdentity(request.getIdentity());
    if (eventAttributesFailure != null) {
      failedRequestBuilder.setFailure(
          DefaultDataConverter.STANDARD_INSTANCE.exceptionToFailure(eventAttributesFailure));
    }

    processFailWorkflowTask(
        failedRequestBuilder.build(), ctx, timeoutWorkflowTaskIfRecurringFailure);
  }

  private boolean unhandledCommand(RespondWorkflowTaskCompletedRequest request) {
    if (!hasCompletionCommand(request.getCommandsList())) {
      return false;
    }
    // A buffered TimerFired that this same completion cancels is dropped, not delivered, so it is
    // not new work the workflow failed to handle. The real server removes it while processing the
    // CancelTimer, before it reaches the completion command.
    Set<String> canceledFiredTimerIds = new HashSet<>();
    for (Command command : request.getCommandsList()) {
      if (command.getCommandType() == CommandType.COMMAND_TYPE_CANCEL_TIMER) {
        String timerId = command.getCancelTimerCommandAttributes().getTimerId();
        if (!timers.containsKey(timerId)) {
          canceledFiredTimerIds.add(timerId);
        }
      }
    }
    for (RequestContext ctx2 : workflowTaskStateMachine.getData().bufferedEvents) {
      for (HistoryEvent event : ctx2.getEvents()) {
        boolean droppedFire =
            event.getEventType() == EVENT_TYPE_TIMER_FIRED
                && canceledFiredTimerIds.contains(
                    event.getTimerFiredEventAttributes().getTimerId());
        if (!droppedFire) {
          return true;
        }
      }
    }
    return false;
  }

  private boolean unhandledMessages(RespondWorkflowTaskCompletedRequest request) {
    return (!workflowTaskStateMachine.getData().updateRequestBuffer.isEmpty()
        && hasCompletionCommand(request.getCommandsList()));
  }

  private boolean hasCompletionCommand(List<Command> commands) {
    for (Command command : commands) {
      if (WorkflowExecutionUtils.isWorkflowExecutionCompleteCommand(command)) {
        return true;
      }
    }
    return false;
  }

  private void processCommand(
      RequestContext ctx,
      Command d,
      List<Message> messages,
      String identity,
      long workflowTaskCompletedId) {
    switch (d.getCommandType()) {
      case COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION:
        processCompleteWorkflowExecution(
            ctx,
            d.getCompleteWorkflowExecutionCommandAttributes(),
            workflowTaskCompletedId,
            identity);
        break;
      case COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION:
        processFailWorkflowExecution(
            ctx, d.getFailWorkflowExecutionCommandAttributes(), workflowTaskCompletedId, identity);
        break;
      case COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION:
        processCancelWorkflowExecution(
            ctx, d.getCancelWorkflowExecutionCommandAttributes(), workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION:
        processContinueAsNewWorkflowExecution(
            ctx,
            d.getContinueAsNewWorkflowExecutionCommandAttributes(),
            workflowTaskCompletedId,
            identity);
        break;
      case COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK:
        processScheduleActivityTask(
            ctx,
            d.getScheduleActivityTaskCommandAttributes(),
            d.hasUserMetadata() ? d.getUserMetadata() : null,
            workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK:
        processRequestCancelActivityTask(
            ctx, d.getRequestCancelActivityTaskCommandAttributes(), workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_START_TIMER:
        processStartTimer(
            ctx,
            d.getStartTimerCommandAttributes(),
            d.hasUserMetadata() ? d.getUserMetadata() : null,
            workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_CANCEL_TIMER:
        processCancelTimer(ctx, d.getCancelTimerCommandAttributes(), workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION:
        processStartChildWorkflow(
            ctx,
            d.getStartChildWorkflowExecutionCommandAttributes(),
            d.hasUserMetadata() ? d.getUserMetadata() : null,
            workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION:
        processSignalExternalWorkflowExecution(
            ctx, d.getSignalExternalWorkflowExecutionCommandAttributes(), workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_RECORD_MARKER:
        processRecordMarker(
            ctx,
            d.getRecordMarkerCommandAttributes(),
            d.hasUserMetadata() ? d.getUserMetadata() : null,
            workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION:
        processRequestCancelExternalWorkflowExecution(
            ctx,
            d.getRequestCancelExternalWorkflowExecutionCommandAttributes(),
            workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES:
        processUpsertWorkflowSearchAttributes(
            ctx, d.getUpsertWorkflowSearchAttributesCommandAttributes(), workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES:
        processModifyWorkflowProperties(
            ctx, d.getModifyWorkflowPropertiesCommandAttributes(), workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_PROTOCOL_MESSAGE:
        processProtocolMessageAttributes(
            ctx,
            d.getProtocolMessageCommandAttributes(),
            messages,
            identity,
            workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION:
        processScheduleNexusOperation(
            ctx,
            d.getScheduleNexusOperationCommandAttributes(),
            d.hasUserMetadata() ? d.getUserMetadata() : null,
            workflowTaskCompletedId);
        break;
      case COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION:
        processRequestCancelNexusOperation(
            ctx, d.getRequestCancelNexusOperationCommandAttributes(), workflowTaskCompletedId);
        break;
      default:
        throw Status.INVALID_ARGUMENT
            .withDescription("Unknown command type: " + d.getCommandType() + " for " + d)
            .asRuntimeException();
    }
  }

  private void processMessage(
      RequestContext ctx, Message msg, String identity, long workflowTaskCompletedId) {
    String clazzName = msg.getBody().getTypeUrl().split("/")[1];

    try {
      switch (clazzName) {
        case "temporal.api.update.v1.Acceptance":
          processAcceptanceMessage(
              ctx, msg, msg.getBody().unpack(Acceptance.class), workflowTaskCompletedId);
          break;
        case "temporal.api.update.v1.Rejection":
          processRejectionMessage(
              ctx, msg, msg.getBody().unpack(Rejection.class), workflowTaskCompletedId);
          break;
        case "temporal.api.update.v1.Response":
          processOutcomeMessage(
              ctx, msg, msg.getBody().unpack(Response.class), workflowTaskCompletedId);
          break;
        default:
          throw Status.INVALID_ARGUMENT
              .withDescription(
                  "Unknown message type: " + msg.getProtocolInstanceId() + " for " + msg)
              .asRuntimeException();
      }
    } catch (InvalidProtocolBufferException e) {
      throw new RuntimeException(e);
    }
  }

  private void processScheduleNexusOperation(
      RequestContext ctx,
      ScheduleNexusOperationCommandAttributes attr,
      UserMetadata metadata,
      long workflowTaskCompletedId) {
    Endpoint endpoint = nexusEndpointStore.getEndpointByName(attr.getEndpoint());
    StateMachine<StateMachines.NexusOperationData> operation =
        newNexusOperation(endpoint, metadata);
    long scheduleEventId = ctx.getNextEventId();
    nexusOperations.put(scheduleEventId, operation);

    operation.action(Action.INITIATE, ctx, attr, workflowTaskCompletedId);
    // Record the current attempt of this request to be used in the timeout handler
    // of this request to make sure we are timing out the correct request.
    int attempt = operation.getData().getAttempt();
    ctx.addTimer(
        ProtobufTimeUtils.toJavaDuration(operation.getData().requestTimeout),
        () -> timeoutNexusRequest(scheduleEventId, "StartNexusOperation", attempt),
        "StartNexusOperation request timeout");
    if (attr.hasScheduleToCloseTimeout()
        && Durations.toMillis(attr.getScheduleToCloseTimeout()) > 0) {
      // ScheduleToCloseTimeout is the total time from the start of the operation to the end of the
      // operation
      // so the attempt is not relevant here.
      ctx.addTimer(
          ProtobufTimeUtils.toJavaDuration(attr.getScheduleToCloseTimeout()),
          () ->
              timeoutNexusOperation(
                  scheduleEventId,
                  TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
                  operation.getData().getAttempt()),
          "NexusOperation ScheduleToCloseTimeout");
    }
    if (attr.hasScheduleToStartTimeout()
        && Durations.toMillis(attr.getScheduleToStartTimeout()) > 0) {
      // ScheduleToStartTimeout is the time from schedule to start (or completion if synchronous)
      ctx.addTimer(
          ProtobufTimeUtils.toJavaDuration(attr.getScheduleToStartTimeout()),
          () ->
              timeoutNexusOperation(
                  scheduleEventId,
                  TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START,
                  operation.getData().getAttempt()),
          "NexusOperation ScheduleToStartTimeout");
    }
    ctx.lockTimer("processScheduleNexusOperation");
  }

  private void processRequestCancelNexusOperation(
      RequestContext ctx,
      RequestCancelNexusOperationCommandAttributes attr,
      long workflowTaskCompletedId) {
    long scheduleEventId = attr.getScheduledEventId();
    StateMachine<NexusOperationData> operation = nexusOperations.get(scheduleEventId);
    if (operation == null) {
      throw Status.INVALID_ARGUMENT
          .withDescription("Nexus operation not found for scheduleEventId=" + scheduleEventId)
          .asRuntimeException();
    }

    if (operation.getState() == State.INITIATED) {
      // TODO: properly support cancel before start once server does
      ctx.addEvent(
          HistoryEvent.newBuilder()
              .setEventType(EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUESTED)
              .setNexusOperationCancelRequestedEventAttributes(
                  NexusOperationCancelRequestedEventAttributes.newBuilder()
                      .setScheduledEventId(attr.getScheduledEventId())
                      .setWorkflowTaskCompletedEventId(workflowTaskCompletedId))
              .build());
      Failure canceled =
          Failure.newBuilder()
              .setMessage("operation canceled before it was started")
              .setCanceledFailureInfo(CanceledFailureInfo.getDefaultInstance())
              .build();
      operation.action(Action.CANCEL, ctx, canceled, workflowTaskCompletedId);
      nexusOperations.remove(scheduleEventId);
      ctx.setNeedWorkflowTask(true);
    } else {
      operation.action(Action.REQUEST_CANCELLATION, ctx, null, workflowTaskCompletedId);
      ctx.onCommit(
          historySize -> {
            nexusCancelRequestedEventIds.put(
                scheduleEventId, operation.getData().cancelRequestedEventId);
          });
      ctx.addTimer(
          ProtobufTimeUtils.toJavaDuration(operation.getData().requestTimeout),
          () ->
              timeoutNexusRequest(
                  scheduleEventId, "CancelNexusOperation", operation.getData().getAttempt()),
          "CancelNexusOperation request timeout");
      ctx.lockTimer("processRequestCancelNexusOperation");
    }
  }

  private void processRequestCancelExternalWorkflowExecution(
      RequestContext ctx,
      RequestCancelExternalWorkflowExecutionCommandAttributes attr,
      long workflowTaskCompletedId) {
    if (externalCancellations.containsKey(attr.getWorkflowId())) {
      // TODO: validate that this matches the service behavior
      throw Status.FAILED_PRECONDITION
          .withDescription("cancellation already requested for workflowId=" + attr.getWorkflowId())
          .asRuntimeException();
    }
    StateMachine<CancelExternalData> cancelStateMachine =
        StateMachines.newCancelExternalStateMachine();
    externalCancellations.put(attr.getWorkflowId(), cancelStateMachine);
    cancelStateMachine.action(StateMachines.Action.INITIATE, ctx, attr, workflowTaskCompletedId);
    ForkJoinPool.commonPool()
        .execute(
            () -> {
              RequestCancelWorkflowExecutionRequest request =
                  RequestCancelWorkflowExecutionRequest.newBuilder()
                      .setWorkflowExecution(
                          WorkflowExecution.newBuilder().setWorkflowId(attr.getWorkflowId()))
                      .setNamespace(ctx.getNamespace())
                      .setReason(attr.getReason())
                      .build();
              CancelExternalWorkflowExecutionCallerInfo info =
                  new CancelExternalWorkflowExecutionCallerInfo(
                      ctx.getNamespace(), cancelStateMachine.getData().initiatedEventId, this);
              try {
                service.requestCancelWorkflowExecution(request, Optional.of(info));
              } catch (Exception e) {
                log.error("Failure to request cancel external workflow", e);
              }
            });
  }

  @Override
  public void reportCancelRequested(ExternalWorkflowExecutionCancelRequestedEventAttributes a) {
    update(
        ctx -> {
          if (isTerminalState()) {
            return;
          }
          StateMachine<CancelExternalData> cancellationRequest =
              externalCancellations.get(a.getWorkflowExecution().getWorkflowId());
          cancellationRequest.action(
              StateMachines.Action.START, ctx, a.getWorkflowExecution().getRunId(), 0);
          scheduleWorkflowTask(ctx);
          // No need to lock until completion as child workflow might skip
          // time as well
          //          ctx.unlockTimer();
        });
  }

  private void processRecordMarker(
      RequestContext ctx,
      RecordMarkerCommandAttributes attr,
      UserMetadata metadata,
      long workflowTaskCompletedId) {
    if (attr.getMarkerName().isEmpty()) {
      throw Status.INVALID_ARGUMENT.withDescription("marker name is required").asRuntimeException();
    }

    MarkerRecordedEventAttributes.Builder marker =
        MarkerRecordedEventAttributes.newBuilder()
            .setMarkerName(attr.getMarkerName())
            .setWorkflowTaskCompletedEventId(workflowTaskCompletedId)
            .putAllDetails(attr.getDetailsMap());
    if (attr.hasHeader()) {
      marker.setHeader(attr.getHeader());
    }
    if (attr.hasFailure()) {
      marker.setFailure(attr.getFailure());
    }
    HistoryEvent.Builder event =
        HistoryEvent.newBuilder()
            .setEventType(EventType.EVENT_TYPE_MARKER_RECORDED)
            .setMarkerRecordedEventAttributes(marker);
    if (metadata != null) {
      event.setUserMetadata(metadata);
    }
    ctx.addEvent(event.build());
  }

  private void processCancelTimer(
      RequestContext ctx, CancelTimerCommandAttributes d, long workflowTaskCompletedId) {
    String timerId = d.getTimerId();
    StateMachine<TimerData> timer = timers.get(timerId);
    if (timer == null) {
      // The timer fired while this workflow task was running, so its TimerFired is buffered and
      // the worker has not seen it. Record the cancel; mergeBufferedEvents drops the fire.
      HistoryEvent bufferedFire = findBufferedTimerFired(timerId);
      if (bufferedFire == null) {
        throw Status.INVALID_ARGUMENT
            .withDescription("invalid history builder state for action")
            .asRuntimeException();
      }
      StateMachines.addTimerCanceledEvent(
          ctx,
          timerId,
          bufferedFire.getTimerFiredEventAttributes().getStartedEventId(),
          workflowTaskCompletedId);
      return;
    }
    timer.action(StateMachines.Action.CANCEL, ctx, d, workflowTaskCompletedId);
    timers.remove(timerId);
  }

  private void processRequestCancelActivityTask(
      RequestContext ctx,
      RequestCancelActivityTaskCommandAttributes a,
      long workflowTaskCompletedId) {
    long scheduledEventId = a.getScheduledEventId();
    StateMachine<?> activity = activities.get(scheduledEventId);
    if (activity == null && hasBufferedActivityFinish(scheduledEventId)) {
      // The activity finished while this workflow task was running. Record the request ahead of
      // the buffered finish event, which the worker then sees as the outcome.
      StateMachines.addActivityTaskCancelRequestedEvent(
          ctx, scheduledEventId, workflowTaskCompletedId);
      return;
    }
    if (activity == null) {
      throw Status.FAILED_PRECONDITION
          .withDescription("ACTIVITY_UNKNOWN for scheduledEventId=" + scheduledEventId)
          .asRuntimeException();
    }
    State beforeState = activity.getState();
    activity.action(StateMachines.Action.REQUEST_CANCELLATION, ctx, a, workflowTaskCompletedId);
    if (beforeState == StateMachines.State.INITIATED) {
      // request is null here, because it's caused not by a separate cancel request, but by a
      // command
      activity.action(StateMachines.Action.CANCEL, ctx, null, 0);
      activities.remove(scheduledEventId);
      ctx.setNeedWorkflowTask(true);
    }
  }

  private void processScheduleActivityTask(
      RequestContext ctx,
      ScheduleActivityTaskCommandAttributes attributes,
      UserMetadata metadata,
      long workflowTaskCompletedId) {
    attributes = validateScheduleActivityTask(attributes);
    String activityId = attributes.getActivityId();
    Long activityScheduledEventId = activityById.get(activityId);
    if (activityScheduledEventId != null) {
      throw Status.FAILED_PRECONDITION
          .withDescription("Already open activity with " + activityId)
          .asRuntimeException();
    }
    StateMachine<ActivityTaskData> activityStateMachine =
        newActivityStateMachine(store, this.startRequest, metadata);
    long activityScheduleId = ctx.getNextEventId();
    activities.put(activityScheduleId, activityStateMachine);
    activityById.put(activityId, activityScheduleId);
    activityStateMachine.action(
        StateMachines.Action.INITIATE, ctx, attributes, workflowTaskCompletedId);
    ActivityTaskScheduledEventAttributes scheduledEvent =
        activityStateMachine.getData().scheduledEvent;
    int attempt = activityStateMachine.getData().getAttempt();
    // TODO(quinn) If the first attempt fails, it is not clear this timer will work as expected
    ctx.addTimer(
        ProtobufTimeUtils.toJavaDuration(scheduledEvent.getScheduleToCloseTimeout()),
        () ->
            timeoutActivity(
                activityScheduleId, TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, attempt),
        "Activity ScheduleToCloseTimeout");
    ctx.addTimer(
        ProtobufTimeUtils.toJavaDuration(scheduledEvent.getScheduleToStartTimeout()),
        () ->
            timeoutActivity(
                activityScheduleId, TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START, attempt),
        "Activity ScheduleToStartTimeout");
    ctx.lockTimer("processScheduleActivityTask");
  }

  /**
   * The logic is copied from history service implementation of validateActivityScheduleAttributes
   * function.
   */
  private ScheduleActivityTaskCommandAttributes validateScheduleActivityTask(
      ScheduleActivityTaskCommandAttributes a) {
    ScheduleActivityTaskCommandAttributes.Builder result = a.toBuilder();
    if (!a.hasTaskQueue() || a.getTaskQueue().getName().isEmpty()) {
      throw Status.INVALID_ARGUMENT
          .withDescription("TaskQueue is not set on workflow task")
          .asRuntimeException();
    }
    if (a.getActivityId().isEmpty()) {
      throw Status.INVALID_ARGUMENT
          .withDescription("ActivityId is not set on workflow task")
          .asRuntimeException();
    }
    if (!a.hasActivityType() || a.getActivityType().getName().isEmpty()) {
      throw Status.INVALID_ARGUMENT
          .withDescription("ActivityType is not set on workflow task")
          .asRuntimeException();
    }
    // Only attempt to deduce and fill in unspecified timeouts only when all timeouts are
    // zero or greater
    if (Durations.compare(a.getScheduleToCloseTimeout(), Durations.ZERO) < 0
        || Durations.compare(a.getScheduleToStartTimeout(), Durations.ZERO) < 0
        || Durations.compare(a.getStartToCloseTimeout(), Durations.ZERO) < 0
        || Durations.compare(a.getHeartbeatTimeout(), Durations.ZERO) < 0) {
      throw Status.INVALID_ARGUMENT
          .withDescription("A valid timeout may not be negative.")
          .asRuntimeException();
    }
    com.google.protobuf.Duration workflowRunTimeout = this.startRequest.getWorkflowRunTimeout();
    boolean validScheduleToClose =
        Durations.compare(a.getScheduleToCloseTimeout(), Durations.ZERO) > 0;
    boolean validScheduleToStart =
        Durations.compare(a.getScheduleToStartTimeout(), Durations.ZERO) > 0;
    boolean validStartToClose = Durations.compare(a.getStartToCloseTimeout(), Durations.ZERO) > 0;

    if (validScheduleToClose) {
      if (validScheduleToStart) {
        result.setScheduleToStartTimeout(
            Durations.fromMillis(
                Math.min(
                    Durations.toMillis(a.getScheduleToStartTimeout()),
                    Durations.toMillis(a.getScheduleToCloseTimeout()))));
      } else {
        result.setScheduleToStartTimeout(a.getScheduleToCloseTimeout());
      }
      if (validStartToClose) {
        result.setStartToCloseTimeout(
            Durations.fromMillis(
                Math.min(
                    Durations.toMillis(a.getStartToCloseTimeout()),
                    Durations.toMillis(a.getScheduleToCloseTimeout()))));
      } else {
        result.setStartToCloseTimeout(a.getScheduleToCloseTimeout());
      }
    } else if (validStartToClose) {
      // We are in !validScheduleToClose due to the first if above
      result.setScheduleToCloseTimeout(workflowRunTimeout);
      if (!validScheduleToStart) {
        result.setScheduleToStartTimeout(workflowRunTimeout);
      }
    } else {
      // Deduction failed as there's not enough information to fill in missing timeouts.
      throw Status.INVALID_ARGUMENT
          .withDescription(
              "A valid StartToClose or ScheduleToCloseTimeout is not set on workflow task.")
          .asRuntimeException();
    }
    // ensure activity timeout never larger than workflow run timeout
    if (Durations.compare(workflowRunTimeout, Durations.ZERO) > 0) {
      if (Durations.compare(a.getScheduleToCloseTimeout(), workflowRunTimeout) > 0) {
        result.setScheduleToCloseTimeout(workflowRunTimeout);
      }
      if (Durations.compare(a.getScheduleToStartTimeout(), workflowRunTimeout) > 0) {
        result.setScheduleToStartTimeout(workflowRunTimeout);
      }
      if (Durations.compare(a.getStartToCloseTimeout(), workflowRunTimeout) > 0) {
        result.setStartToCloseTimeout(workflowRunTimeout);
      }
      if (Durations.compare(a.getHeartbeatTimeout(), workflowRunTimeout) > 0) {
        result.setHeartbeatTimeout(workflowRunTimeout);
      }
    }

    // if scheduleToClose is set, heartbeat timeout should not be larger than scheduleToClose
    if (validScheduleToClose) {
      if (Durations.compare(a.getHeartbeatTimeout(), a.getScheduleToCloseTimeout()) > 0) {
        result.setHeartbeatTimeout(a.getScheduleToCloseTimeout());
      }
    }

    return result.build();
  }

  private void processStartChildWorkflow(
      RequestContext ctx,
      StartChildWorkflowExecutionCommandAttributes a,
      UserMetadata metadata,
      long workflowTaskCompletedId) {
    a = validateStartChildExecutionAttributes(a);
    StateMachine<ChildWorkflowData> child =
        StateMachines.newChildWorkflowStateMachine(
            service, a.getWorkflowId(), a.getWorkflowType().getName(), metadata);
    childWorkflows.put(ctx.getNextEventId(), child);
    child.action(StateMachines.Action.INITIATE, ctx, a, workflowTaskCompletedId);
    ctx.lockTimer("processStartChildWorkflow");
  }

  /** Clone of the validateStartChildExecutionAttributes from historyEngine.go */
  private StartChildWorkflowExecutionCommandAttributes validateStartChildExecutionAttributes(
      StartChildWorkflowExecutionCommandAttributes a) {
    if (a == null) {
      throw Status.INVALID_ARGUMENT
          .withDescription(
              "StartChildWorkflowExecutionCommandAttributes is not set on workflow task")
          .asRuntimeException();
    }

    if (a.getWorkflowId().isEmpty()) {
      throw Status.INVALID_ARGUMENT
          .withDescription("Required field WorkflowId is not set on workflow task")
          .asRuntimeException();
    }

    if (!a.hasWorkflowType() || a.getWorkflowType().getName().isEmpty()) {
      throw Status.INVALID_ARGUMENT
          .withDescription("Required field WorkflowType is not set on workflow task")
          .asRuntimeException();
    }

    StartChildWorkflowExecutionCommandAttributes.Builder ab = a.toBuilder();
    if (a.hasRetryPolicy()) {
      ab.setRetryPolicy(validateAndOverrideRetryPolicy(a.getRetryPolicy()));
    }

    // Inherit task queue from parent workflow execution if not provided on workflow task
    if (!ab.hasTaskQueue()) {
      ab.setTaskQueue(startRequest.getTaskQueue());
    }

    // Inherit workflow task timeout from parent workflow execution if not provided on workflow task
    if (Durations.compare(a.getWorkflowTaskTimeout(), Durations.ZERO) <= 0) {
      ab.setWorkflowTaskTimeout(startRequest.getWorkflowTaskTimeout());
    }

    return ab.build();
  }

  private void processSignalExternalWorkflowExecution(
      RequestContext ctx,
      SignalExternalWorkflowExecutionCommandAttributes a,
      long workflowTaskCompletedId) {
    String signalId = UUID.randomUUID().toString();
    StateMachine<SignalExternalData> signalStateMachine =
        StateMachines.newSignalExternalStateMachine();
    externalSignals.put(signalId, signalStateMachine);
    signalStateMachine.action(StateMachines.Action.INITIATE, ctx, a, workflowTaskCompletedId);
    ForkJoinPool.commonPool()
        .execute(
            () -> {
              try {
                service.signalExternalWorkflowExecution(signalId, a, this);
              } catch (Exception e) {
                log.error("Failure signalling an external workflow execution", e);
                releaseSignalExternalTimeSkippingLockOnce(
                    signalId, "processSignalExternalWorkflowExecution");
              }
            });
    ctx.lockTimer("processSignalExternalWorkflowExecution");
  }

  @Override
  public void completeSignalExternalWorkflowExecution(String signalId, String runId) {
    try {
      update(
          ctx -> {
            StateMachine<SignalExternalData> signal = getSignal(signalId);
            signal.action(Action.COMPLETE, ctx, runId, 0);
            scheduleWorkflowTask(ctx);
            ctx.unlockTimer("completeSignalExternalWorkflowExecution");
          });
      markSignalExternalTimeSkippingLockReleased(signalId);
    } catch (StatusRuntimeException e) {
      unlockSignalExternalTimerIfWorkflowAlreadyClosed(e, signalId);
      throw e;
    }
  }

  @Override
  public void failSignalExternalWorkflowExecution(
      String signalId, SignalExternalWorkflowExecutionFailedCause cause) {
    try {
      update(
          ctx -> {
            StateMachine<SignalExternalData> signal = getSignal(signalId);
            signal.action(Action.FAIL, ctx, cause, 0);
            scheduleWorkflowTask(ctx);
            ctx.unlockTimer("failSignalExternalWorkflowExecution");
          });
      markSignalExternalTimeSkippingLockReleased(signalId);
    } catch (StatusRuntimeException e) {
      unlockSignalExternalTimerIfWorkflowAlreadyClosed(e, signalId);
      throw e;
    }
  }

  private StateMachine<SignalExternalData> getSignal(String signalId) {
    StateMachine<SignalExternalData> signal = externalSignals.get(signalId);
    if (signal == null) {
      throw Status.FAILED_PRECONDITION
          .withDescription("unknown signalId: " + signalId)
          .asRuntimeException();
    }
    return signal;
  }

  // TODO: insert a single workflow task failure into the history
  @Override
  public void failWorkflowTask(RespondWorkflowTaskFailedRequest request) {
    completeWorkflowTaskUpdate(
        ctx -> processFailWorkflowTask(request, ctx, false),
        null); // reset sticky attributes to null
  }

  private void processFailWorkflowTask(
      RespondWorkflowTaskFailedRequest request,
      RequestContext ctx,
      boolean timeoutWorkflowTaskIfRecurringFailure) {
    WorkflowTaskData data = workflowTaskStateMachine.getData();
    if (timeoutWorkflowTaskIfRecurringFailure && data.attempt >= 2) {
      // server drops failures after the second attempt and let the workflow task timeout
      return;
    }
    boolean isGrpcMessageTooLarge =
        request.getCause()
            == WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_GRPC_MESSAGE_TOO_LARGE;
    if (isGrpcMessageTooLarge) {
      // The real server records a FORCE_CLOSE_COMMAND cause and terminates the workflow
      request =
          request.toBuilder()
              .setCause(WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND)
              .build();
    }
    workflowTaskStateMachine.action(Action.FAIL, ctx, request, 0);
    mergeBufferedEvents(ctx);
    if (isGrpcMessageTooLarge) {
      workflow.action(
          Action.TERMINATE,
          ctx,
          TerminateWorkflowExecutionRequest.newBuilder().setReason("GrpcMessageTooLarge").build(),
          0);
      workflowTaskStateMachine.getData().workflowCompleted = true;
      processWorkflowCompletionCallbacks(ctx);
    } else {
      scheduleWorkflowTask(ctx);
    }
    ctx.unlockTimer("failWorkflowTask"); // Unlock timer associated with the workflow task
    syncWorkflowTaskTimeSkippingLockedFlag();
  }

  /** Aligns the WFT lock flag with whether a workflow task is still outstanding. */
  private void syncWorkflowTaskTimeSkippingLockedFlag() {
    State s = workflowTaskStateMachine.getState();
    workflowTaskTimeSkippingLocked = (s == State.INITIATED || s == State.STARTED);
  }

  // TODO: insert a single  workflow task timeout into the history
  private void timeoutWorkflowTask(long scheduledEventId) {
    StickyExecutionAttributes previousStickySettings = this.stickyExecutionAttributes;
    try {
      completeWorkflowTaskUpdate(
          ctx -> {
            if (workflowTaskStateMachine == null
                || workflowTaskStateMachine.getData().scheduledEventId != scheduledEventId
                || workflowTaskStateMachine.getState() == State.NONE) {
              // timeout for a previous workflow task
              stickyExecutionAttributes = previousStickySettings; // rollout sticky options
              return;
            }
            workflowTaskStateMachine
                .getData()
                .queryBuffer
                .entrySet()
                .removeIf(queryEntry -> queryEntry.getValue().getResult().isCancelled());
            workflowTaskStateMachine.action(
                StateMachines.Action.TIME_OUT, ctx, TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE, 0);
            mergeBufferedEvents(ctx);
            scheduleWorkflowTask(ctx);
            ctx.unlockTimer(
                "timeoutWorkflowTask"); // Unlock timer associated with the workflow task
            // scheduleWorkflowTask may have re-locked for the replacement task.
            syncWorkflowTaskTimeSkippingLockedFlag();
          },
          null); // reset sticky attributes to null
    } catch (StatusRuntimeException e) {
      if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
        // Terminal workflow: the scheduleWorkflowTask unlock never committed.
        if (isTerminalState()) {
          releaseWorkflowTaskTimeSkippingLockIfHeld("scheduleWorkflowTask");
        }
      } else {
        // Cannot fail to timer threads
        log.error(
            "Failure trying to timeout a workflow task scheduledEventId=" + scheduledEventId, e);
      }
    } catch (Exception e) {
      // Cannot fail to timer threads
      log.error(
          "Failure trying to timeout a workflow task scheduledEventId=" + scheduledEventId, e);
    }
  }

  @Override
  public void childWorkflowStarted(ChildWorkflowExecutionStartedEventAttributes a) {
    updateUnlockingStartChildTimerOnClosedWorkflow(
        a.getInitiatedEventId(),
        ctx -> {
          StateMachine<ChildWorkflowData> child = getChildWorkflow(a.getInitiatedEventId());
          child.action(StateMachines.Action.START, ctx, a, 0);
          scheduleWorkflowTask(ctx);
          // No need to lock until completion as child workflow might skip
          // time as well
          ctx.unlockTimer("childWorkflowStarted");
        });
  }

  @Override
  public void childWorkflowFailed(
      String activityId, ChildWorkflowExecutionFailedEventAttributes a) {
    updateUnlockingStartChildTimerOnClosedWorkflow(
        a.getInitiatedEventId(),
        ctx -> {
          StateMachine<ChildWorkflowData> child = getChildWorkflow(a.getInitiatedEventId());
          child.action(StateMachines.Action.FAIL, ctx, a, 0);
          childWorkflows.remove(a.getInitiatedEventId());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("childWorkflowFailed");
        });
  }

  @Override
  public void childWorkflowTimedOut(
      String activityId, ChildWorkflowExecutionTimedOutEventAttributes a) {
    updateUnlockingStartChildTimerOnClosedWorkflow(
        a.getInitiatedEventId(),
        ctx -> {
          StateMachine<ChildWorkflowData> child = getChildWorkflow(a.getInitiatedEventId());
          child.action(Action.TIME_OUT, ctx, a.getRetryState(), 0);
          childWorkflows.remove(a.getInitiatedEventId());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("childWorkflowTimedOut");
        });
  }

  @Override
  public void failStartChildWorkflow(
      String childId, StartChildWorkflowExecutionFailedEventAttributes a) {
    updateUnlockingStartChildTimerOnClosedWorkflow(
        a.getInitiatedEventId(),
        ctx -> {
          StateMachine<ChildWorkflowData> child = getChildWorkflow(a.getInitiatedEventId());
          child.action(StateMachines.Action.FAIL, ctx, a, 0);
          childWorkflows.remove(a.getInitiatedEventId());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("failStartChildWorkflow");
        });
  }

  @Override
  public void childWorkflowCompleted(
      String activityId, ChildWorkflowExecutionCompletedEventAttributes a) {
    updateUnlockingStartChildTimerOnClosedWorkflow(
        a.getInitiatedEventId(),
        ctx -> {
          StateMachine<ChildWorkflowData> child = getChildWorkflow(a.getInitiatedEventId());
          child.action(StateMachines.Action.COMPLETE, ctx, a, 0);
          childWorkflows.remove(a.getInitiatedEventId());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("childWorkflowCompleted");
        });
  }

  @Override
  public void childWorkflowCanceled(
      String activityId, ChildWorkflowExecutionCanceledEventAttributes a) {
    updateUnlockingStartChildTimerOnClosedWorkflow(
        a.getInitiatedEventId(),
        ctx -> {
          StateMachine<ChildWorkflowData> child = getChildWorkflow(a.getInitiatedEventId());
          child.action(StateMachines.Action.CANCEL, ctx, a, 0);
          childWorkflows.remove(a.getInitiatedEventId());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("childWorkflowCanceled");
        });
  }

  private void processStartTimer(
      RequestContext ctx,
      StartTimerCommandAttributes a,
      UserMetadata metadata,
      long workflowTaskCompletedId) {
    String timerId = a.getTimerId();
    StateMachine<TimerData> timer = timers.get(timerId);

    if (timer != null) {
      throw Status.FAILED_PRECONDITION
          .withDescription("Already open timer with " + timerId)
          .asRuntimeException();
    }
    timer = StateMachines.newTimerStateMachine(metadata);
    timers.put(timerId, timer);
    timer.action(StateMachines.Action.START, ctx, a, workflowTaskCompletedId);
    ctx.addTimer(
        ProtobufTimeUtils.toJavaDuration(a.getStartToFireTimeout()),
        () -> fireTimer(timerId),
        "fire timer");
  }

  private void fireTimer(String timerId) {
    StateMachine<TimerData> timer;
    lock.lock();
    try {
      {
        timer = timers.get(timerId);
        if (timer == null
            || (workflow.getState() != State.STARTED
                && workflow.getState() != State.CANCELLATION_REQUESTED)) {
          return; // canceled already
        }
      }
    } finally {
      lock.unlock();
    }
    try {
      update(
          ctx -> {
            timer.action(StateMachines.Action.COMPLETE, ctx, null, 0);
            timers.remove(timerId);
            scheduleWorkflowTask(ctx);
          });
    } catch (Throwable e) {
      // Cannot fail to timer threads
      log.error("Failure firing a timer", e);
    }
  }

  private void processFailWorkflowExecution(
      RequestContext ctx,
      FailWorkflowExecutionCommandAttributes d,
      long workflowTaskCompletedId,
      String identity) {

    // This should probably follow the retry logic from
    // https://github.com/temporalio/temporal/blob/main/service/history/retry.go#L95
    Failure failure = d.getFailure();
    WorkflowData data = workflow.getData();

    if (data.retryState.isPresent()) {

      TestServiceRetryState rs = data.retryState.get();
      Optional<String> failureType;
      TestServiceRetryState.BackoffInterval backoffInterval;

      if (failure.hasApplicationFailureInfo()) {
        // Application failure
        ApplicationFailureInfo failureInfo = failure.getApplicationFailureInfo();
        if (failureInfo.getNonRetryable()) {
          backoffInterval =
              new TestServiceRetryState.BackoffInterval(
                  RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE);
        } else {
          failureType = Optional.of(failureInfo.getType());
          backoffInterval =
              rs.getBackoffIntervalInSeconds(failureType, store.currentTime(), Optional.empty());
        }
      } else if (failure.hasTerminatedFailureInfo()
          || failure.hasCanceledFailureInfo()
          || (failure.hasServerFailureInfo() && failure.getServerFailureInfo().getNonRetryable())) {
        // Indicate that the failure is not retryable.
        backoffInterval =
            new TestServiceRetryState.BackoffInterval(RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE);
      } else {
        // The failure may be retryable. (E.g. ActivityFailure)
        backoffInterval =
            rs.getBackoffIntervalInSeconds(Optional.empty(), store.currentTime(), Optional.empty());
      }

      if (backoffInterval.getRetryState() == RetryState.RETRY_STATE_IN_PROGRESS) {
        ContinueAsNewWorkflowExecutionCommandAttributes.Builder continueAsNewAttr =
            ContinueAsNewWorkflowExecutionCommandAttributes.newBuilder()
                .setInput(startRequest.getInput())
                .setWorkflowType(startRequest.getWorkflowType())
                .setWorkflowRunTimeout(startRequest.getWorkflowRunTimeout())
                .setWorkflowTaskTimeout(startRequest.getWorkflowTaskTimeout())
                .setBackoffStartInterval(
                    ProtobufTimeUtils.toProtoDuration(backoffInterval.getInterval()));
        if (startRequest.hasTaskQueue()) {
          continueAsNewAttr.setTaskQueue(startRequest.getTaskQueue());
        }
        if (startRequest.hasRetryPolicy()) {
          continueAsNewAttr.setRetryPolicy(startRequest.getRetryPolicy());
        }
        if (startRequest.hasHeader()) {
          continueAsNewAttr.setHeader(startRequest.getHeader());
        }
        if (startRequest.hasMemo()) {
          continueAsNewAttr.setMemo(startRequest.getMemo());
        }
        // TODO
        ContinueAsNewWorkflowExecutionCommandAttributes continueAsNewCommand =
            continueAsNewAttr.build();
        workflow.action(Action.CONTINUE_AS_NEW, ctx, continueAsNewCommand, workflowTaskCompletedId);
        workflowTaskStateMachine.getData().workflowCompleted = true;
        HistoryEvent event = ctx.getEvents().get(ctx.getEvents().size() - 1);
        WorkflowExecutionContinuedAsNewEventAttributes continuedAsNewEventAttributes =
            event.getWorkflowExecutionContinuedAsNewEventAttributes();

        Optional<TestServiceRetryState> continuedRetryState =
            Optional.of(rs.getNextAttempt(Optional.of(failure)));
        service.continueAsNew(
            startRequest,
            continueAsNewCommand,
            continuedAsNewEventAttributes,
            continuedRetryState,
            identity,
            getExecutionId(),
            workflow.getData().firstExecutionRunId,
            this,
            parent,
            parentChildInitiatedEventId);
        return;
      }
    }

    if (!Strings.isNullOrEmpty(data.cronSchedule)) {
      startNewCronRun(
          ctx,
          workflowTaskCompletedId,
          identity,
          data,
          data.lastCompletionResult,
          Optional.of(failure));
      return;
    }

    workflow.action(StateMachines.Action.FAIL, ctx, d, workflowTaskCompletedId);
    workflowTaskStateMachine.getData().workflowCompleted = true;
    processWorkflowCompletionCallbacks(ctx);
    if (parent.isPresent()) {
      ctx.lockTimer("processFailWorkflowExecution notify parent"); // unlocked by the parent
      ChildWorkflowExecutionFailedEventAttributes a =
          ChildWorkflowExecutionFailedEventAttributes.newBuilder()
              .setInitiatedEventId(parentChildInitiatedEventId.getAsLong())
              .setFailure(failure)
              .setWorkflowType(startRequest.getWorkflowType())
              .setNamespace(ctx.getNamespace())
              .setWorkflowExecution(ctx.getExecution())
              .build();
      ForkJoinPool.commonPool()
          .execute(
              () -> {
                try {
                  parent
                      .get()
                      .childWorkflowFailed(ctx.getExecutionId().getWorkflowId().getWorkflowId(), a);
                } catch (StatusRuntimeException e) {
                  // Parent might already close
                  unlockTimeSkippingIfParentAlreadyClosed(
                      e,
                      "processFailWorkflowExecution notify parent",
                      "Failure reporting child failure");
                } catch (Throwable e) {
                  log.error("Failure reporting child failure", e);
                }
              });
    }
  }

  private void processCompleteWorkflowExecution(
      RequestContext ctx,
      CompleteWorkflowExecutionCommandAttributes d,
      long workflowTaskCompletedId,
      String identity) {
    WorkflowData data = workflow.getData();
    if (!Strings.isNullOrEmpty(data.cronSchedule)) {
      startNewCronRun(
          ctx, workflowTaskCompletedId, identity, data, d.getResult(), Optional.empty());
      return;
    }

    workflow.action(StateMachines.Action.COMPLETE, ctx, d, workflowTaskCompletedId);
    workflowTaskStateMachine.getData().workflowCompleted = true;
    processWorkflowCompletionCallbacks(ctx);
    // cancel run timer to avoid time skipping to the workflow run timeout which defaults to 10
    // years
    workflow.getData().runTimerCancellationHandle.apply();
    if (parent.isPresent()) {
      ctx.lockTimer("processCompleteWorkflowExecution notify parent"); // unlocked by the parent
      ChildWorkflowExecutionCompletedEventAttributes a =
          ChildWorkflowExecutionCompletedEventAttributes.newBuilder()
              .setInitiatedEventId(parentChildInitiatedEventId.getAsLong())
              .setResult(d.getResult())
              .setNamespace(ctx.getNamespace())
              .setWorkflowExecution(ctx.getExecution())
              .setWorkflowType(startRequest.getWorkflowType())
              .build();
      ForkJoinPool.commonPool()
          .execute(
              () -> {
                try {
                  parent
                      .get()
                      .childWorkflowCompleted(
                          ctx.getExecutionId().getWorkflowId().getWorkflowId(), a);
                } catch (StatusRuntimeException e) {
                  // Parent might already close
                  unlockTimeSkippingIfParentAlreadyClosed(
                      e,
                      "processCompleteWorkflowExecution notify parent",
                      "Failure reporting child completion");
                } catch (Throwable e) {
                  log.error("Failure reporting child completion", e);
                }
              });
    }
  }

  private void startNewCronRun(
      RequestContext ctx,
      long workflowTaskCompletedId,
      String identity,
      WorkflowData data,
      Payloads lastCompletionResult,
      Optional<Failure> lastFailure) {
    Objects.requireNonNull(lastFailure);

    Duration backoffInterval = getBackoffInterval(data.cronSchedule, store.currentTime());
    ContinueAsNewWorkflowExecutionCommandAttributes.Builder builder =
        ContinueAsNewWorkflowExecutionCommandAttributes.newBuilder()
            .setInput(startRequest.getInput())
            .setWorkflowType(startRequest.getWorkflowType())
            .setWorkflowRunTimeout(startRequest.getWorkflowRunTimeout())
            .setWorkflowTaskTimeout(startRequest.getWorkflowTaskTimeout())
            .setTaskQueue(startRequest.getTaskQueue())
            .setBackoffStartInterval(ProtobufTimeUtils.toProtoDuration(backoffInterval))
            .setRetryPolicy(startRequest.getRetryPolicy())
            .setLastCompletionResult(lastCompletionResult);
    lastFailure.ifPresent(builder::setFailure);
    ContinueAsNewWorkflowExecutionCommandAttributes continueAsNewCommandAttr = builder.build();
    workflow.action(Action.CONTINUE_AS_NEW, ctx, continueAsNewCommandAttr, workflowTaskCompletedId);
    workflowTaskStateMachine.getData().workflowCompleted = true;
    HistoryEvent event = ctx.getEvents().get(ctx.getEvents().size() - 1);
    WorkflowExecutionContinuedAsNewEventAttributes continuedAsNewEventAttributes =
        event.getWorkflowExecutionContinuedAsNewEventAttributes();
    service.continueAsNew(
        startRequest,
        continueAsNewCommandAttr,
        continuedAsNewEventAttributes,
        Optional.empty(),
        identity,
        getExecutionId(),
        workflow.getData().firstExecutionRunId,
        this,
        parent,
        parentChildInitiatedEventId);
  }

  private void processCancelWorkflowExecution(
      RequestContext ctx,
      CancelWorkflowExecutionCommandAttributes d,
      long workflowTaskCompletedId) {
    workflow.action(StateMachines.Action.CANCEL, ctx, d, workflowTaskCompletedId);
    workflowTaskStateMachine.getData().workflowCompleted = true;
    processWorkflowCompletionCallbacks(ctx);
    if (parent.isPresent()) {
      ctx.lockTimer("processCancelWorkflowExecution notify parent"); // unlocked by the parent
      ChildWorkflowExecutionCanceledEventAttributes a =
          ChildWorkflowExecutionCanceledEventAttributes.newBuilder()
              .setInitiatedEventId(parentChildInitiatedEventId.getAsLong())
              .setDetails(d.getDetails())
              .setNamespace(ctx.getNamespace())
              .setWorkflowExecution(ctx.getExecution())
              .setWorkflowType(startRequest.getWorkflowType())
              .build();
      ForkJoinPool.commonPool()
          .execute(
              () -> {
                try {
                  parent
                      .get()
                      .childWorkflowCanceled(
                          ctx.getExecutionId().getWorkflowId().getWorkflowId(), a);
                } catch (StatusRuntimeException e) {
                  // Parent might already close
                  unlockTimeSkippingIfParentAlreadyClosed(
                      e,
                      "processCancelWorkflowExecution notify parent",
                      "Failure reporting child cancellation");
                } catch (Throwable e) {
                  log.error("Failure reporting child cancellation", e);
                }
              });
    }
  }

  private void processContinueAsNewWorkflowExecution(
      RequestContext ctx,
      ContinueAsNewWorkflowExecutionCommandAttributes d,
      long workflowTaskCompletedId,
      String identity) {
    workflow.action(Action.CONTINUE_AS_NEW, ctx, d, workflowTaskCompletedId);
    workflowTaskStateMachine.getData().workflowCompleted = true;
    HistoryEvent event = ctx.getEvents().get(ctx.getEvents().size() - 1);
    service.continueAsNew(
        startRequest,
        d,
        event.getWorkflowExecutionContinuedAsNewEventAttributes(),
        workflow.getData().retryState,
        identity,
        getExecutionId(),
        workflow.getData().firstExecutionRunId,
        this,
        parent,
        parentChildInitiatedEventId);
  }

  private void processWorkflowCompletionCallbacks(RequestContext ctx) {
    Optional<HistoryEvent> completionEvent = getCompletionEvent(ctx.getEvents());
    if (!completionEvent.isPresent()) {
      return;
    }

    updates.forEach(
        (k, updateStateMachine) -> {
          if (!(updateStateMachine.getState() == StateMachines.State.COMPLETED
              || updateStateMachine.getState() == StateMachines.State.FAILED)) {
            updateStateMachine.action(
                Action.COMPLETE,
                ctx,
                Message.newBuilder()
                    .setBody(
                        Any.pack(
                            Response.newBuilder()
                                .setOutcome(
                                    Outcome.newBuilder()
                                        .setFailure(FAILED_UPDATE_ON_WF_COMPLETION)
                                        .build())
                                .build()))
                    .build(),
                completionEvent.get().getEventId());
          }
        });

    for (Callback cb : completionCallbacks) {
      if (!cb.hasNexus()) {
        // test server only supports nexus callbacks currently
        log.warn("skipping non-nexus completion callback");
        continue;
      }

      String serializedRef = cb.getNexus().getHeaderOrThrow("operation-reference");
      NexusOperationRef ref = NexusOperationRef.fromBytes(serializedRef.getBytes());

      io.temporal.api.nexus.v1.Link startLink =
          workflowEventToNexusLink(
              Link.WorkflowEvent.newBuilder()
                  .setNamespace(ctx.getNamespace())
                  .setWorkflowId(ctx.getExecution().getWorkflowId())
                  .setRunId(ctx.getExecution().getRunId())
                  .setEventRef(
                      Link.WorkflowEvent.EventReference.newBuilder()
                          .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
                          .build())
                  .build());

      try {
        service.completeNexusOperation(
            ref, ctx.getExecution().getWorkflowId(), startLink, completionEvent.get());
      } catch (StatusRuntimeException e) {
        // Callback destination not found should not block processing the callbacks nor
        // completing the workflow.
        if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
          throw e;
        }
      }
    }
  }

  private WorkflowTaskFailedCause processUpsertWorkflowSearchAttributes(
      RequestContext ctx,
      UpsertWorkflowSearchAttributesCommandAttributes attr,
      long workflowTaskCompletedId) {
    visibilityStore.upsertSearchAttributesForExecution(
        ctx.getExecutionId(), attr.getSearchAttributes());

    UpsertWorkflowSearchAttributesEventAttributes.Builder upsertEventAttr =
        UpsertWorkflowSearchAttributesEventAttributes.newBuilder()
            .setSearchAttributes(attr.getSearchAttributes())
            .setWorkflowTaskCompletedEventId(workflowTaskCompletedId);
    HistoryEvent event =
        HistoryEvent.newBuilder()
            .setEventType(EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES)
            .setUpsertWorkflowSearchAttributesEventAttributes(upsertEventAttr)
            .build();
    ctx.addEvent(event);
    return null;
  }

  /** processModifyWorkflowProperties handles ModifyWorkflowPropertiesCommandAttributes */
  private void processModifyWorkflowProperties(
      RequestContext ctx,
      ModifyWorkflowPropertiesCommandAttributes attr,
      long workflowTaskCompletedId) {
    // Update workflow properties
    currentMemo = mergeMemo(currentMemo, attr.getUpsertedMemo().getFieldsMap());

    WorkflowPropertiesModifiedEventAttributes.Builder propModifiedEventAttr =
        WorkflowPropertiesModifiedEventAttributes.newBuilder()
            .setUpsertedMemo(attr.getUpsertedMemo())
            .setWorkflowTaskCompletedEventId(workflowTaskCompletedId);
    HistoryEvent event =
        HistoryEvent.newBuilder()
            .setEventType(EventType.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED)
            .setWorkflowPropertiesModifiedEventAttributes(propModifiedEventAttr)
            .build();
    ctx.addEvent(event);
  }

  /**
   * processProtocolMessageAttributes handles protocol messages, it is expected to look up the
   * {@code Message} in the given {@code List<Message>} process that message and remove that {@code
   * Message} from the list.
   */
  private WorkflowTaskFailedCause processProtocolMessageAttributes(
      RequestContext ctx,
      ProtocolMessageCommandAttributes attr,
      List<Message> messages,
      String identity,
      long workflowTaskCompletedId) {
    Message orderedMsg =
        messages.stream()
            .filter(msg -> msg.getId().equals(attr.getMessageId()))
            .findFirst()
            .map(
                msg -> {
                  messages.remove(msg);
                  return msg;
                })
            .get();
    processMessage(ctx, orderedMsg, identity, workflowTaskCompletedId);
    return null;
  }

  private void processAcceptanceMessage(
      RequestContext ctx, Message msg, Acceptance acceptance, long workflowTaskCompletedId) {
    String protocolInstanceId = msg.getProtocolInstanceId();
    StateMachine<UpdateWorkflowExecutionData> update = updates.get(protocolInstanceId);

    if (update != null) {
      throw Status.FAILED_PRECONDITION
          .withDescription("Already accepted update with Id " + protocolInstanceId)
          .asRuntimeException();
    }
    UpdateWorkflowExecution u =
        workflowTaskStateMachine.getData().updateRequest.get(protocolInstanceId);

    update =
        StateMachines.newUpdateWorkflowExecution(
            protocolInstanceId, u.getRequest().getRequest(), u.getAccepted(), u.getOutcome());
    updates.put(protocolInstanceId, update);
    update.action(StateMachines.Action.START, ctx, msg, workflowTaskCompletedId);
  }

  private void processRejectionMessage(
      RequestContext ctx, Message msg, Rejection rejection, long workflowTaskCompletedId) {
    String protocolInstanceId = msg.getProtocolInstanceId();
    StateMachine<UpdateWorkflowExecutionData> update = updates.get(protocolInstanceId);

    if (update != null) {
      throw Status.FAILED_PRECONDITION
          .withDescription("Already accepted update with Id " + protocolInstanceId)
          .asRuntimeException();
    }
    UpdateWorkflowExecution u =
        workflowTaskStateMachine.getData().updateRequest.get(msg.getProtocolInstanceId());
    // If an update validation fail, do not write to history and do not store the update.
    ctx.onCommit(
        (int historySize) -> {
          u.getOutcome().complete(Outcome.newBuilder().setFailure(rejection.getFailure()).build());
          u.getAccepted().complete(false);
        });
  }

  private void processOutcomeMessage(
      RequestContext ctx, Message msg, Response response, long workflowTaskCompletedId) {
    String protocolInstanceId = msg.getProtocolInstanceId();
    StateMachine<UpdateWorkflowExecutionData> update = updates.get(protocolInstanceId);

    if (update == null) {
      throw Status.FAILED_PRECONDITION
          .withDescription("No update with Id " + protocolInstanceId)
          .asRuntimeException();
    }
    update.action(Action.COMPLETE, ctx, msg, workflowTaskCompletedId);
  }

  @Override
  @Nullable
  public PollWorkflowTaskQueueResponse startWorkflow(
      boolean continuedAsNew,
      @Nullable PollWorkflowTaskQueueRequest eagerWorkflowTaskDispatchPollRequest,
      @Nullable Consumer<TestWorkflowMutableState> withStart) {
    AtomicReference<TestWorkflowStore.WorkflowTask> eagerWorkflowTask = new AtomicReference<>();
    // need to grab the lock here to ensure that a `withStart` is executed together with the start
    lock.lock();
    try {
      update(
          ctx -> {
            visibilityStore.upsertSearchAttributesForExecution(
                ctx.getExecutionId(), startRequest.getSearchAttributes());
            workflow.action(StateMachines.Action.START, ctx, startRequest, 0);
            Duration backoffStartInterval =
                ProtobufTimeUtils.toJavaDuration(workflow.getData().backoffStartInterval);
            if (backoffStartInterval.compareTo(Duration.ZERO) > 0) {
              // no eager dispatch if backoff is set
              ctx.addTimer(
                  backoffStartInterval,
                  () -> {
                    try {
                      update(this::scheduleWorkflowTask);
                    } catch (StatusRuntimeException e) {
                      // NOT_FOUND is expected as timers are not removed
                      if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                        log.error("Failure trying to add task for an delayed workflow retry", e);
                      }
                    } catch (Throwable e) {
                      log.error("Failure trying to add task for an delayed workflow retry", e);
                    }
                  },
                  "delayedFirstWorkflowTask");
            } else {
              scheduleWorkflowTask(ctx);
              if (eagerWorkflowTaskDispatchPollRequest != null) {
                // we don't want this workflow task to escape and to be put on a matching task
                // queue,
                // we have the poll request already waiting for it
                eagerWorkflowTask.set(ctx.resetWorkflowTaskForMatching());
              }
            }

            Duration runTimeout =
                ProtobufTimeUtils.toJavaDuration(startRequest.getWorkflowRunTimeout());
            if (backoffStartInterval.compareTo(Duration.ZERO) > 0) {
              runTimeout = runTimeout.plus(backoffStartInterval);
            }
            workflow.getData().runTimerCancellationHandle =
                ctx.addTimer(runTimeout, this::timeoutWorkflow, "workflow execution timeout");
          });

      // e.g. apply signal (signal-with-start) or update (update-with-start)
      if (withStart != null) {
        withStart.accept(this);
      }
    } catch (StatusRuntimeException e) {
      if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
        throw Status.INTERNAL.withCause(e).withDescription(e.getMessage()).asRuntimeException();
      }
      throw e;
    } finally {
      lock.unlock();
    }

    if (!continuedAsNew && parent.isPresent()) {
      ChildWorkflowExecutionStartedEventAttributes a =
          ChildWorkflowExecutionStartedEventAttributes.newBuilder()
              .setInitiatedEventId(parentChildInitiatedEventId.getAsLong())
              .setWorkflowExecution(getExecutionId().getExecution())
              .setNamespace(getExecutionId().getNamespace())
              .setWorkflowType(startRequest.getWorkflowType())
              .build();

      // notifying the parent state machine in the same transaction and thread, otherwise the parent
      // may see
      // completion before start if it's done asynchronously.
      try {
        parent.get().childWorkflowStarted(a);
      } catch (StatusRuntimeException e) {
        // NOT_FOUND is expected as the parent might just close by now.
        if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
          log.error("Failure reporting child completion", e);
        }
      } catch (Exception e) {
        log.error("Failure trying to add task for an delayed workflow retry", e);
      }
    }

    if (eagerWorkflowTask.get() != null) {
      PollWorkflowTaskQueueResponse.Builder task = eagerWorkflowTask.get().getTask();
      startWorkflowTask(task, eagerWorkflowTaskDispatchPollRequest);
      return task.build();
    }

    return null;
  }

  private void scheduleWorkflowTask(RequestContext ctx) {
    State beforeState = workflowTaskStateMachine.getState();
    workflowTaskStateMachine.action(StateMachines.Action.INITIATE, ctx, startRequest, 0);
    // Do not lock if there is an outstanding workflow task.
    if (beforeState == State.NONE && workflowTaskStateMachine.getState() == State.INITIATED) {
      ctx.lockTimer("scheduleWorkflowTask");
      workflowTaskTimeSkippingLocked = true;
    }
  }

  private boolean mergeBufferedEvents(RequestContext ctx) {
    java.util.List<RequestContext> buffered = workflowTaskStateMachine.getData().bufferedEvents;
    Set<String> canceledTimerFires = canceledTimerFires(ctx);
    boolean hadBufferedEvents = false;
    for (RequestContext deferredCtx : buffered) {
      if (dropCanceledTimerFires(deferredCtx, canceledTimerFires)) {
        continue;
      }
      ctx.add(deferredCtx);
      hadBufferedEvents = true;
    }
    buffered.clear();
    return hadBufferedEvents;
  }

  /** Keys ({@code timerId/startedEventId}) of the timers {@code ctx} records as canceled. */
  private static Set<String> canceledTimerFires(RequestContext ctx) {
    Set<String> keys = new HashSet<>();
    for (HistoryEvent event : ctx.getEvents()) {
      if (event.getEventType() == EVENT_TYPE_TIMER_CANCELED) {
        TimerCanceledEventAttributes canceled = event.getTimerCanceledEventAttributes();
        keys.add(canceled.getTimerId() + "/" + canceled.getStartedEventId());
      }
    }
    return keys;
  }

  /**
   * Removes buffered {@code TimerFired} events for timers this completion canceled, as the real
   * server's {@code GetAndRemoveTimerFireEvent} does.
   *
   * @return true when the buffered context held nothing but such fires and should be skipped, so a
   *     dropped fire does not schedule another workflow task on its own
   */
  private static boolean dropCanceledTimerFires(
      RequestContext deferredCtx, Set<String> canceledTimerFires) {
    if (canceledTimerFires.isEmpty()) {
      return false;
    }
    List<HistoryEvent> events = deferredCtx.getEvents();
    boolean removed =
        events.removeIf(
            event ->
                event.getEventType() == EVENT_TYPE_TIMER_FIRED
                    && canceledTimerFires.contains(
                        event.getTimerFiredEventAttributes().getTimerId()
                            + "/"
                            + event.getTimerFiredEventAttributes().getStartedEventId()));
    return removed
        && events.isEmpty()
        && deferredCtx.getActivityTasks().isEmpty()
        && deferredCtx.getNexusTasks().isEmpty();
  }

  @Override
  public void startActivityTask(
      PollActivityTaskQueueResponseOrBuilder task, PollActivityTaskQueueRequest pollRequest) {
    try {
      update(
          ctx -> {
            String activityId = task.getActivityId();
            StateMachine<ActivityTaskData> activityStateMachine =
                getPendingActivityById(activityId);
            activityStateMachine.action(StateMachines.Action.START, ctx, pollRequest, 0);
            ActivityTaskData data = activityStateMachine.getData();
            data.identity = pollRequest.getIdentity();
            Duration startToCloseTimeout =
                ProtobufTimeUtils.toJavaDuration(data.scheduledEvent.getStartToCloseTimeout());
            Duration heartbeatTimeout =
                ProtobufTimeUtils.toJavaDuration(data.scheduledEvent.getHeartbeatTimeout());
            long scheduledEventId = activityStateMachine.getData().scheduledEventId;
            if (startToCloseTimeout.compareTo(Duration.ZERO) > 0) {
              int attempt = data.getAttempt();
              ctx.addTimer(
                  startToCloseTimeout,
                  () -> {
                    timeoutActivity(
                        scheduledEventId, TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE, attempt);
                  },
                  "Activity StartToCloseTimeout");
            }
            updateHeartbeatTimer(
                ctx, scheduledEventId, activityStateMachine, startToCloseTimeout, heartbeatTimeout);
          });
    } catch (StatusRuntimeException e) {
      // Safety net: activity task arrived after the run closed (e.g. Schedule + ContinueAsNew in
      // one workflow task). Matching unlock is normally releaseInitiatedActivityTimeSkippingLocks.
      if (e.getStatus().getCode() == Status.Code.NOT_FOUND && isTerminalState()) {
        lock.lock();
        try {
          Long scheduledEventId = activityById.get(task.getActivityId());
          if (scheduledEventId != null) {
            releaseScheduleActivityTimeSkippingLockOnce(
                scheduledEventId, "processScheduleActivityTask");
            releaseActivityRetryTimeSkippingLockOnce(scheduledEventId, "activityRetryTimer");
          }
        } finally {
          lock.unlock();
        }
      }
      throw e;
    }
  }

  @Override
  public boolean isTerminalState() {
    State workflowState = workflow.getState();
    return isTerminalState(workflowState);
  }

  @Override
  public RequestIdInfo getRequestIdInfo(@Nonnull String requestId) {
    return this.requestIdInfos.get(requestId);
  }

  @Override
  public void attachRequestId(@Nonnull String requestId, EventType eventType, long eventId) {
    this.requestIdInfos.put(
        requestId,
        RequestIdInfo.newBuilder()
            .setEventType(eventType)
            .setEventId(eventId)
            .setBuffered(eventId == BUFFERED_EVENT_ID)
            .build());
  }

  private void updateHeartbeatTimer(
      RequestContext ctx,
      long activityId,
      StateMachine<ActivityTaskData> activity,
      Duration startToCloseTimeout,
      Duration heartbeatTimeout) {
    if (heartbeatTimeout.compareTo(Duration.ZERO) > 0
        && heartbeatTimeout.compareTo(startToCloseTimeout) < 0) {
      ActivityTaskData data = activity.getData();
      data.lastHeartbeatTime = clock.getAsLong();
      int attempt = data.getAttempt();
      ctx.addTimer(
          heartbeatTimeout,
          () -> timeoutActivity(activityId, TimeoutType.TIMEOUT_TYPE_HEARTBEAT, attempt),
          "Activity Heartbeat Timeout");
    }
  }

  @Override
  public void completeActivityTask(
      long scheduledEventId, RespondActivityTaskCompletedRequest request) {
    updateUnlockingScheduleActivityTimerOnClosedWorkflow(
        scheduledEventId,
        ctx -> {
          StateMachine<ActivityTaskData> activity =
              getPendingActivityByScheduledEventId(scheduledEventId);
          throwIfTaskTokenDoesntMatch(request.getTaskToken(), activity.getData());
          activity.action(StateMachines.Action.COMPLETE, ctx, request, 0);
          removeActivity(scheduledEventId);
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("completeActivityTask");
          markScheduleActivityTimeSkippingLockReleased(scheduledEventId);
          markActivityRetryTimeSkippingLockReleased(scheduledEventId);
        });
  }

  @Override
  public void completeActivityTaskById(
      String activityId, RespondActivityTaskCompletedByIdRequest request) {
    updateUnlockingScheduleActivityTimerOnClosedWorkflowByActivityId(
        activityId,
        ctx -> {
          StateMachine<ActivityTaskData> activity = getPendingActivityById(activityId);
          long scheduledEventId = activity.getData().scheduledEventId;
          activity.action(StateMachines.Action.COMPLETE, ctx, request, 0);
          removeActivity(scheduledEventId);
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("completeActivityTaskById");
          markScheduleActivityTimeSkippingLockReleased(scheduledEventId);
          markActivityRetryTimeSkippingLockReleased(scheduledEventId);
        });
  }

  @Override
  public void failActivityTask(long scheduledEventId, RespondActivityTaskFailedRequest request) {
    updateUnlockingScheduleActivityTimerOnClosedWorkflow(
        scheduledEventId,
        ctx -> {
          StateMachine<ActivityTaskData> activity =
              getPendingActivityByScheduledEventId(scheduledEventId);
          throwIfTaskTokenDoesntMatch(request.getTaskToken(), activity.getData());
          activity.action(StateMachines.Action.FAIL, ctx, request, 0);
          if (isTerminalState(activity.getState())) {
            removeActivity(scheduledEventId);
            scheduleWorkflowTask(ctx);
          } else {
            addActivityRetryTimer(ctx, activity);
          }
          // Allow time skipping when waiting for retry
          ctx.unlockTimer("failActivityTask");
          markScheduleActivityTimeSkippingLockReleased(scheduledEventId);
          markActivityRetryTimeSkippingLockReleased(scheduledEventId);
        });
  }

  private void addActivityRetryTimer(RequestContext ctx, StateMachine<ActivityTaskData> activity) {
    ActivityTaskData data = activity.getData();
    int attempt = data.getAttempt();
    ctx.addTimer(
        ProtobufTimeUtils.toJavaDuration(data.nextBackoffInterval),
        () -> {
          // Timers are not removed, so skip if it is not for this attempt.
          if (activity.getState() != State.INITIATED && data.getAttempt() != attempt) {
            return;
          }
          LockHandle lockHandle =
              timerService.lockTimeSkipping(
                  "activityRetryTimer " + activity.getData().scheduledEvent.getActivityId());
          boolean unlockTimer = false;
          try {
            // TODO this lock is getting releases somewhere on the activity completion.
            // We should rework it on passing the lockHandle downstream and using it for the release
            update(ctx1 -> ctx1.addActivityTask(data.activityTask));
            heldActivityRetryTimeSkippingLocks.add(activity.getData().scheduledEventId);
          } catch (StatusRuntimeException e) {
            // NOT_FOUND is expected as timers are not removed
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
              log.error("Failure trying to add task for an activity retry", e);
            }
            unlockTimer = true;
          } catch (Exception e) {
            unlockTimer = true;
            // Cannot fail to timer threads
            log.error("Failure trying to add task for an activity retry", e);
          } finally {
            if (unlockTimer) {
              // Allow time skipping when waiting for an activity retry
              lockHandle.unlock(
                  "activityRetryTimer " + activity.getData().scheduledEvent.getActivityId());
            }
          }
        },
        "Activity Retry");
  }

  @Override
  public void failActivityTaskById(
      String activityId, RespondActivityTaskFailedByIdRequest request) {
    updateUnlockingScheduleActivityTimerOnClosedWorkflowByActivityId(
        activityId,
        ctx -> {
          StateMachine<ActivityTaskData> activity = getPendingActivityById(activityId);
          throwIfActivityNotInFlightState(activity.getState());
          long scheduledEventId = activity.getData().scheduledEventId;
          activity.action(StateMachines.Action.FAIL, ctx, request, 0);
          if (isTerminalState(activity.getState())) {
            removeActivity(scheduledEventId);
            scheduleWorkflowTask(ctx);
          } else {
            addActivityRetryTimer(ctx, activity);
          }
          ctx.unlockTimer("failActivityTaskById");
          markScheduleActivityTimeSkippingLockReleased(scheduledEventId);
          markActivityRetryTimeSkippingLockReleased(scheduledEventId);
        });
  }

  @Override
  public void cancelActivityTask(
      long scheduledEventId, RespondActivityTaskCanceledRequest request) {
    updateUnlockingScheduleActivityTimerOnClosedWorkflow(
        scheduledEventId,
        ctx -> {
          StateMachine<ActivityTaskData> activity =
              getPendingActivityByScheduledEventId(scheduledEventId);
          throwIfTaskTokenDoesntMatch(request.getTaskToken(), activity.getData());
          throwIfActivityNotInFlightState(activity.getState());
          activity.action(StateMachines.Action.CANCEL, ctx, request, 0);
          removeActivity(scheduledEventId);
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("cancelActivityTask");
          markScheduleActivityTimeSkippingLockReleased(scheduledEventId);
          markActivityRetryTimeSkippingLockReleased(scheduledEventId);
        });
  }

  @Override
  public void cancelActivityTaskById(
      String activityId, RespondActivityTaskCanceledByIdRequest request) {
    updateUnlockingScheduleActivityTimerOnClosedWorkflowByActivityId(
        activityId,
        ctx -> {
          StateMachine<ActivityTaskData> activity = getPendingActivityById(activityId);
          throwIfActivityNotInFlightState(activity.getState());
          long scheduledEventId = activity.getData().scheduledEventId;
          activity.action(StateMachines.Action.CANCEL, ctx, request, 0);
          removeActivity(scheduledEventId);
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("cancelActivityTaskById");
          markScheduleActivityTimeSkippingLockReleased(scheduledEventId);
          markActivityRetryTimeSkippingLockReleased(scheduledEventId);
        });
  }

  @Override
  public boolean heartbeatActivityTask(long scheduledEventId, Payloads details) {
    AtomicBoolean result = new AtomicBoolean();
    update(
        ctx -> {
          StateMachine<ActivityTaskData> activity =
              getPendingActivityByScheduledEventId(scheduledEventId);
          throwIfActivityNotInFlightState(activity.getState());
          activity.action(StateMachines.Action.UPDATE, ctx, details, 0);
          if (activity.getState() == StateMachines.State.CANCELLATION_REQUESTED) {
            result.set(true);
          }
          ActivityTaskData data = activity.getData();
          data.lastHeartbeatTime = clock.getAsLong();
          Duration startToCloseTimeout =
              ProtobufTimeUtils.toJavaDuration(data.scheduledEvent.getStartToCloseTimeout());
          Duration heartbeatTimeout =
              ProtobufTimeUtils.toJavaDuration(data.scheduledEvent.getHeartbeatTimeout());
          updateHeartbeatTimer(
              ctx, scheduledEventId, activity, startToCloseTimeout, heartbeatTimeout);
        });
    return result.get();
  }

  @Override
  public boolean heartbeatActivityTaskById(String id, Payloads details, String identity) {
    StateMachine<ActivityTaskData> activity = getPendingActivityById(id);
    return heartbeatActivityTask(activity.getData().scheduledEventId, details);
  }

  private void timeoutActivity(long scheduledEventId, TimeoutType timeoutType, int timeoutAttempt) {
    boolean unlockTimer = true;
    try {
      update(
          ctx -> {
            StateMachine<ActivityTaskData> activity =
                getPendingActivityByScheduledEventId(scheduledEventId);

            int attempt = activity.getData().getAttempt();
            if (timeoutAttempt != attempt
                || (activity.getState() != State.INITIATED
                    && activity.getState() != State.STARTED)) {
              throw Status.NOT_FOUND.withDescription("Outdated timer").asRuntimeException();
            }
            if (timeoutType == TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START
                && activity.getState() != StateMachines.State.INITIATED) {
              throw Status.INTERNAL.withDescription("Not in INITIATED").asRuntimeException();
            }
            if (timeoutType == TimeoutType.TIMEOUT_TYPE_HEARTBEAT) {
              // Deal with timers which are never canceled
              long heartbeatTimeout =
                  Durations.toMillis(activity.getData().scheduledEvent.getHeartbeatTimeout());
              if (clock.getAsLong() - activity.getData().lastHeartbeatTime < heartbeatTimeout) {
                throw Status.NOT_FOUND.withDescription("Timer fired earlier").asRuntimeException();
              }
            }
            activity.action(StateMachines.Action.TIME_OUT, ctx, timeoutType, 0);
            if (isTerminalState(activity.getState())) {
              removeActivity(scheduledEventId);
              scheduleWorkflowTask(ctx);
            } else {
              addActivityRetryTimer(ctx, activity);
            }
          });
    } catch (StatusRuntimeException e) {
      // NOT_FOUND is expected as timers are not removed. If the workflow is already closed,
      // release the schedule lock at most once — completion and every timeout type can race.
      if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
        if (isTerminalState() || !activities.containsKey(scheduledEventId)) {
          releaseScheduleActivityTimeSkippingLockOnce(
              scheduledEventId, "processScheduleActivityTask");
          releaseActivityRetryTimeSkippingLockOnce(scheduledEventId, "activityRetryTimer");
        }
        unlockTimer = false;
      } else {
        log.error("Failure trying to add task for an activity retry", e);
        unlockTimer = false;
      }
    } catch (Exception e) {
      // Cannot fail to timer threads
      log.error("Failure trying to timeout an activity", e);
    } finally {
      if (unlockTimer) {
        releaseScheduleActivityTimeSkippingLockOnce(
            scheduledEventId, "timeoutActivity: " + scheduledEventId);
        releaseActivityRetryTimeSkippingLockOnce(
            scheduledEventId, "timeoutActivity retry: " + scheduledEventId);
      }
    }
  }

  @Override
  public void startNexusOperation(
      long scheduledEventId, String clientIdentity, StartOperationResponse.Async resp) {
    update(
        ctx -> {
          StateMachine<NexusOperationData> operation = getPendingNexusOperation(scheduledEventId);
          if (operation.getState() == State.STARTED) {
            // Operation was already started (e.g. from a previous attempt before retry).
            return;
          }
          operation.action(StateMachines.Action.START, ctx, resp, 0);
          operation.getData().identity = clientIdentity;

          // Add start-to-close timeout timer if configured
          NexusOperationScheduledEventAttributes scheduledEvent =
              operation.getData().scheduledEvent;
          if (scheduledEvent.hasStartToCloseTimeout()
              && Durations.toMillis(scheduledEvent.getStartToCloseTimeout()) > 0) {
            // StartToCloseTimeout measures from when the operation started to when it completes
            ctx.addTimer(
                ProtobufTimeUtils.toJavaDuration(scheduledEvent.getStartToCloseTimeout()),
                () ->
                    timeoutNexusOperation(
                        scheduledEventId,
                        TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE,
                        operation.getData().getAttempt()),
                "NexusOperation StartToCloseTimeout");
          }

          scheduleWorkflowTask(ctx);
        });
  }

  @Override
  public void cancelNexusOperation(NexusOperationRef ref, Failure failure) {
    update(
        ctx -> {
          StateMachine<NexusOperationData> operation =
              getPendingNexusOperation(ref.getScheduledEventId());
          if (!operationInFlight(operation.getState())) {
            return;
          }
          operation.action(Action.CANCEL, ctx, failure, 0);
          nexusOperations.remove(ref.getScheduledEventId());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("cancelNexusOperation");
        });
  }

  /**
   * Resolves the cancelRequestedEventId for a nexus operation, checking both the active operations
   * map and the persisted cancel request IDs (for operations that have already completed/removed).
   */
  private long resolveCancelRequestedEventId(long scheduledEventId) {
    StateMachine<NexusOperationData> operation = nexusOperations.get(scheduledEventId);
    if (operation != null) {
      return operation.getData().cancelRequestedEventId;
    }
    Long stored = nexusCancelRequestedEventIds.get(scheduledEventId);
    return stored != null ? stored : 0;
  }

  @Override
  public void cancelNexusOperationRequestAcknowledge(NexusOperationRef ref) {
    update(
        ctx -> {
          StateMachine<NexusOperationData> operation =
              nexusOperations.get(ref.getScheduledEventId());
          if (operation != null && !operationInFlight(operation.getState())) {
            return;
          }
          long cancelRequestedEventId = resolveCancelRequestedEventId(ref.getScheduledEventId());
          if (cancelRequestedEventId == 0) {
            return;
          }
          ctx.addEvent(
              HistoryEvent.newBuilder()
                  .setEventType(EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED)
                  .setNexusOperationCancelRequestCompletedEventAttributes(
                      NexusOperationCancelRequestCompletedEventAttributes.newBuilder()
                          .setScheduledEventId(ref.getScheduledEventId())
                          .setRequestedEventId(cancelRequestedEventId))
                  .build());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("cancelNexusOperationRequestAcknowledge");
        });
  }

  @Override
  public void failNexusOperationCancelRequest(NexusOperationRef ref, Failure failure) {
    update(
        ctx -> {
          long cancelRequestedEventId = resolveCancelRequestedEventId(ref.getScheduledEventId());
          if (cancelRequestedEventId == 0) {
            return;
          }
          ctx.addEvent(
              HistoryEvent.newBuilder()
                  .setEventType(EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED)
                  .setNexusOperationCancelRequestFailedEventAttributes(
                      NexusOperationCancelRequestFailedEventAttributes.newBuilder()
                          .setScheduledEventId(ref.getScheduledEventId())
                          .setRequestedEventId(cancelRequestedEventId)
                          .setFailure(failure))
                  .build());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("failNexusOperationCancelRequest");
        });
  }

  @Override
  public void completeNexusOperation(NexusOperationRef ref, Payload result) {
    update(
        ctx -> {
          StateMachine<NexusOperationData> operation =
              getPendingNexusOperation(ref.getScheduledEventId());
          operation.action(Action.COMPLETE, ctx, result, 0);
          nexusOperations.remove(ref.getScheduledEventId());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("completeNexusOperation");
        });
  }

  @Override
  public void completeAsyncNexusOperation(
      NexusOperationRef ref,
      Payload result,
      String operationToken,
      io.temporal.api.nexus.v1.Link startLink) {
    update(
        ctx -> {
          StateMachine<NexusOperationData> operation =
              getPendingNexusOperation(ref.getScheduledEventId());
          if (operation.getState() == State.INITIATED) {
            // Received completion before start, so fabricate started event.
            StartOperationResponse.Async start =
                StartOperationResponse.Async.newBuilder()
                    .setOperationToken(operationToken)
                    .addLinks(startLink)
                    .build();
            operation.action(Action.START, ctx, start, 0);
          }
          operation.action(Action.COMPLETE, ctx, result, 0);
          nexusOperations.remove(ref.getScheduledEventId());
          scheduleWorkflowTask(ctx);
          ctx.unlockTimer("completeNexusOperation");
        });
  }

  @Override
  public void failNexusOperation(NexusOperationRef ref, Failure failure) {
    update(
        ctx -> {
          StateMachine<NexusOperationData> operation =
              getPendingNexusOperation(ref.getScheduledEventId());
          operation.action(StateMachines.Action.FAIL, ctx, failure, 0);
          if (isTerminalState(operation.getState())) {
            nexusOperations.remove(ref.getScheduledEventId());
            scheduleWorkflowTask(ctx);
          } else {
            retryNexusTask(ctx, operation);
          }
          // Allow time skipping when waiting for retry
          ctx.unlockTimer("failNexusOperation");
        });
  }

  private void timeoutNexusOperation(
      long scheduledEventId, TimeoutType timeoutType, int timeoutAttempt) {
    boolean unlockTimer = true;
    try {
      update(
          ctx -> {
            StateMachine<NexusOperationData> operation = getPendingNexusOperation(scheduledEventId);
            int attempt = operation.getData().getAttempt();
            if (timeoutAttempt != attempt
                || (operation.getState() != State.INITIATED
                    && operation.getState() != State.STARTED)) {
              throw Status.NOT_FOUND.withDescription("Timer fired earlier").asRuntimeException();
            }
            operation.action(StateMachines.Action.TIME_OUT, ctx, timeoutType, 0);
            nexusOperations.remove(scheduledEventId);
            scheduleWorkflowTask(ctx);
          });
    } catch (StatusRuntimeException e) {
      // NOT_FOUND is expected as timers are not removed
      if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
        log.error("Failure trying to timeout a Nexus operation", e);
      }
      unlockTimer = false;
    } catch (Exception e) {
      // Cannot fail to timer threads
      log.error("Failure trying to timeout a Nexus operation", e);
    } finally {
      if (unlockTimer) {
        timerService.unlockTimeSkipping("timeoutNexusOperation: " + scheduledEventId);
      }
    }
  }

  private void timeoutNexusRequest(long scheduledEventId, String requestMethod, int attempt) {
    boolean unlockTimer = true;
    try {
      update(
          ctx -> {
            StateMachine<NexusOperationData> operation = getPendingNexusOperation(scheduledEventId);
            if (attempt != operation.getData().getAttempt()
                || isTerminalState(operation.getState())
                || operation.getState() == State.STARTED) {
              throw Status.NOT_FOUND.withDescription("Timer fired earlier").asRuntimeException();
            }

            Failure failure =
                Failure.newBuilder()
                    .setMessage(requestMethod + " timed out")
                    .setApplicationFailureInfo(
                        ApplicationFailureInfo.newBuilder().setNonRetryable(false))
                    .build();
            operation.action(StateMachines.Action.FAIL, ctx, failure, 0);

            if (isTerminalState(operation.getState())) {
              nexusOperations.remove(scheduledEventId);
              scheduleWorkflowTask(ctx);
            } else {
              retryNexusTask(ctx, operation);
            }
          });
    } catch (StatusRuntimeException e) {
      // NOT_FOUND is expected as timers are not removed
      if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
        log.error("Failure trying to add task for a Nexus operation retry", e);
      }
      unlockTimer = false;
    } catch (Exception e) {
      // Cannot fail to timer threads
      log.error("Failure trying to timeout a Nexus operation", e);
    } finally {
      if (unlockTimer) {
        timerService.unlockTimeSkipping("timeoutNexusOperation: " + scheduledEventId);
      }
    }
  }

  private void retryNexusTask(RequestContext ctx, StateMachine<NexusOperationData> operation) {
    State prevState = operation.getState();
    NexusOperationData data = operation.getData();
    int attempt = data.getAttempt();
    ctx.addTimer(
        ProtobufTimeUtils.toJavaDuration(data.nextBackoffInterval),
        () -> {
          // Timers are not removed, so skip if it is not for this attempt.
          if (operation.getState() != prevState && data.getAttempt() != attempt) {
            return;
          }

          LockHandle lockHandle =
              timerService.lockTimeSkipping(
                  "nexusOperationRetryTimer " + operation.getData().operationToken);
          boolean unlockTimer = false;
          data.isBackingOff = false;

          try {
            data.nexusTask.setDeadline(Timestamps.add(ctx.currentTime(), data.requestTimeout));
            update(ctx1 -> ctx1.addNexusTask(data.nexusTask));
          } catch (StatusRuntimeException e) {
            // NOT_FOUND is expected as timers are not removed
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
              log.error("Failure trying to add task for a Nexus operation retry", e);
            }
            unlockTimer = true;
          } catch (Exception e) {
            log.error("Failure trying to add task for a Nexus operation retry", e);
            unlockTimer = true;
          } finally {
            if (unlockTimer) {
              // Allow time skipping when waiting for an operation retry
              lockHandle.unlock("nexusOperationRetryTimer " + operation.getData().operationToken);
            }
          }
        },
        "Nexus Operation Retry");
  }

  // TODO(maxim): Add workflow retry on run timeout
  private void timeoutWorkflow() {
    lock.lock();
    try {
      {
        if (isTerminalState(workflow.getState())) {
          return;
        }
      }
    } finally {
      lock.unlock();
    }
    try {
      update(
          ctx -> {
            if (isTerminalState(workflow.getState())) {
              return;
            }
            // TODO(maxim): real retry status
            workflow.action(StateMachines.Action.TIME_OUT, ctx, RetryState.RETRY_STATE_TIMEOUT, 0);
            workflowTaskStateMachine.getData().workflowCompleted = true;
            processWorkflowCompletionCallbacks(ctx);
            releaseOutstandingWorkflowTaskTimeSkippingLock(ctx);
            releaseInitiatedActivityTimeSkippingLocks(ctx);
            releaseInitiatedSignalExternalTimeSkippingLocks(ctx);
            if (parent.isPresent()) {
              ctx.lockTimer("timeoutWorkflow notify parent"); // unlocked by the parent
            }
            ForkJoinPool.commonPool().execute(() -> reportWorkflowTimeoutToParent(ctx));
          });
    } catch (Exception e) {
      // Cannot fail to timer threads
      log.error("Failure trying to timeout a workflow", e);
    }
  }

  /**
   * Force-completion paths (timeout/terminate) do not run workflow-task complete/fail unlocks. If a
   * {@code scheduleWorkflowTask} lock is still held, release it with the completing update.
   */
  private void releaseOutstandingWorkflowTaskTimeSkippingLock(RequestContext ctx) {
    if (!workflowTaskTimeSkippingLocked) {
      return;
    }
    workflowTaskTimeSkippingLocked = false;
    ctx.unlockTimer("scheduleWorkflowTask");
  }

  private void reportWorkflowTimeoutToParent(RequestContext ctx) {
    if (!parent.isPresent()) {
      return;
    }
    try {
      ChildWorkflowExecutionTimedOutEventAttributes a =
          ChildWorkflowExecutionTimedOutEventAttributes.newBuilder()
              .setInitiatedEventId(parentChildInitiatedEventId.getAsLong())
              .setRetryState(RetryState.RETRY_STATE_TIMEOUT) // TODO(maxim): Real status
              .setWorkflowType(startRequest.getWorkflowType())
              .setNamespace(ctx.getNamespace())
              .setWorkflowExecution(ctx.getExecution())
              .build();
      parent.get().childWorkflowTimedOut(ctx.getExecutionId().getWorkflowId().getWorkflowId(), a);
    } catch (StatusRuntimeException e) {
      // NOT_FOUND is expected as parent might already close
      unlockTimeSkippingIfParentAlreadyClosed(
          e, "timeoutWorkflow notify parent", "Failure reporting child timing out");
    } catch (Exception e) {
      log.error("Failure reporting child timing out", e);
    }
  }

  @Override
  public void signal(SignalWorkflowExecutionRequest signalRequest) {
    update(
        ctx -> {
          addExecutionSignaledEvent(ctx, signalRequest);
          scheduleWorkflowTask(ctx);
        });
  }

  @Override
  public void signalFromWorkflow(SignalExternalWorkflowExecutionCommandAttributes a) {
    update(
        ctx -> {
          addExecutionSignaledByExternalEvent(ctx, a);
          scheduleWorkflowTask(ctx);
        });
  }

  @Override
  public UpdateHandle updateWorkflowExecution(
      UpdateWorkflowExecutionRequest request, Deadline deadline) {
    if (request
            .getWaitPolicy()
            .getLifecycleStage()
            .equals(UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED)
        || !request.hasWaitPolicy()) {
      throw Status.INVALID_ARGUMENT
          .withDescription("LifeCycle stage is required")
          .asRuntimeException();
    }
    if (request
        .getWaitPolicy()
        .getLifecycleStage()
        .equals(UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED)) {
      throw Status.PERMISSION_DENIED
          .withDescription("Admitted stage is not supported")
          .asRuntimeException();
    }
    // If the workflow is in a terminal state, return the current state of the update if it
    // completed
    if (isTerminalState()) {
      UpdateHandle updateHandle = getUpdate(request.getRequest().getMeta().getUpdateId());
      if (updateHandle.getOutcome().isDone()) {
        return updateHandle;
      }
      throw Status.NOT_FOUND
          .withDescription("workflow execution already completed")
          .asRuntimeException();
    }
    // Now that we have validated the request we can create the update handle and wait for it to
    // reach the desired stage.
    return getOrCreateUpdate(request);
  }

  @Override
  public PollWorkflowExecutionUpdateResponse pollUpdateWorkflowExecution(
      PollWorkflowExecutionUpdateRequest request, Deadline deadline) {
    UpdateHandle updateHandle = getUpdate(request.getUpdateRef().getUpdateId());
    try {
      // If the workflow is in a terminal state, return the current state of the update if it
      // completed
      if (isTerminalState()) {
        if (updateHandle.getOutcome().isDone()) {
          return PollWorkflowExecutionUpdateResponse.newBuilder()
              .setUpdateRef(updateHandle.getRef())
              .setStage(updateHandle.getStage())
              .setOutcome(updateHandle.getOutcomeNow())
              .build();
        } else {
          throw Status.NOT_FOUND
              .withDescription("workflow execution already completed")
              .asRuntimeException();
        }
      }

      // If no wait policy is specified or is ADMITTED, return the current state of the update
      if (!request.hasWaitPolicy()
          || request
              .getWaitPolicy()
              .getLifecycleStage()
              .equals(UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED)
          || request
              .getWaitPolicy()
              .getLifecycleStage()
              .equals(UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED)) {
        UpdateWorkflowExecutionLifecycleStage stage = updateHandle.getStage();
        PollWorkflowExecutionUpdateResponse.Builder response =
            PollWorkflowExecutionUpdateResponse.newBuilder()
                .setUpdateRef(updateHandle.getRef())
                .setStage(stage);
        if (stage
            == UpdateWorkflowExecutionLifecycleStage
                .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED) {
          response.setOutcome(updateHandle.getOutcomeNow());
        }
        return response.build();
      }

      // Wait for the update to reach the specified stage
      UpdateWorkflowExecutionLifecycleStage reachedStage =
          updateHandle.waitForStage(
              request.getWaitPolicy().getLifecycleStage(),
              deadline.timeRemaining(TimeUnit.MILLISECONDS),
              TimeUnit.MILLISECONDS);
      PollWorkflowExecutionUpdateResponse.Builder response =
          PollWorkflowExecutionUpdateResponse.newBuilder()
              .setUpdateRef(updateHandle.getRef())
              .setStage(reachedStage);
      if (reachedStage == UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED) {
        response.setOutcome(updateHandle.getOutcomeNow());
      }
      return response.build();
    } catch (TimeoutException e) {
      PollWorkflowExecutionUpdateResponse.Builder response =
          PollWorkflowExecutionUpdateResponse.newBuilder()
              .setUpdateRef(request.getUpdateRef())
              .setStage(updateHandle.getStage());
      if (updateHandle.getStage()
          == UpdateWorkflowExecutionLifecycleStage
              .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED) {
        response.setOutcome(updateHandle.getOutcomeNow());
      }
      return response.build();
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof StatusRuntimeException) {
        throw (StatusRuntimeException) cause;
      }
      throw Status.INTERNAL
          .withCause(cause)
          .withDescription(cause.getMessage())
          .asRuntimeException();
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  UpdateHandle getOrCreateUpdate(UpdateWorkflowExecutionRequest updateRequest) {
    // Before sending an update request, make sure the update does not
    // already exist
    lock.lock();
    String updateId = updateRequest.getRequest().getMeta().getUpdateId();
    try {
      Optional<UpdateWorkflowExecution> inflightUpdate =
          workflowTaskStateMachine.getData().getUpdateRequest(updateId);
      if (inflightUpdate.isPresent()) {
        return new UpdateHandle(
            inflightUpdate.get().getId(),
            getExecutionId().getExecution(),
            inflightUpdate.get().getAccepted(),
            inflightUpdate.get().getOutcome());
      }
      StateMachine<UpdateWorkflowExecutionData> acceptedUpdate = updates.get(updateId);
      if (acceptedUpdate != null) {
        return new UpdateHandle(
            acceptedUpdate.getData().id,
            getExecutionId().getExecution(),
            acceptedUpdate.getData().accepted,
            acceptedUpdate.getData().outcome);
      }

      UpdateWorkflowExecution update = new UpdateWorkflowExecution(updateRequest);
      update(
          ctx -> {
            if (workflowTaskStateMachine.getState() == State.NONE) {
              scheduleWorkflowTask(ctx);
            }
            workflowTaskStateMachine.action(Action.UPDATE_WORKFLOW_EXECUTION, ctx, update, 0);
          });
      return new UpdateHandle(
          update.getId(),
          getExecutionId().getExecution(),
          update.getAccepted(),
          update.getOutcome());
    } finally {
      lock.unlock();
    }
  }

  UpdateHandle getUpdate(String updateId) {
    // Before sending an update request, make sure the update does not
    // already exist
    lock.lock();
    try {
      Optional<UpdateWorkflowExecution> inflightUpdate =
          workflowTaskStateMachine.getData().getUpdateRequest(updateId);
      if (inflightUpdate.isPresent()) {
        return new UpdateHandle(
            inflightUpdate.get().getId(),
            getExecutionId().getExecution(),
            inflightUpdate.get().getAccepted(),
            inflightUpdate.get().getOutcome());
      }
      StateMachine<UpdateWorkflowExecutionData> acceptedUpdate = updates.get(updateId);
      if (acceptedUpdate != null) {
        return new UpdateHandle(
            acceptedUpdate.getData().id,
            getExecutionId().getExecution(),
            acceptedUpdate.getData().accepted,
            acceptedUpdate.getData().outcome);
      }
      throw Status.NOT_FOUND
          .withDescription("update " + updateId + " not found")
          .asRuntimeException();

    } finally {
      lock.unlock();
    }
  }

  static class CancelExternalWorkflowExecutionCallerInfo {
    private final String namespace;
    private final long externalInitiatedEventId;
    private final TestWorkflowMutableState caller;

    CancelExternalWorkflowExecutionCallerInfo(
        String namespace, long externalInitiatedEventId, TestWorkflowMutableState caller) {
      this.namespace = namespace;
      this.externalInitiatedEventId = externalInitiatedEventId;
      this.caller = caller;
    }

    public String getNamespace() {
      return namespace;
    }

    public long getExternalInitiatedEventId() {
      return externalInitiatedEventId;
    }

    public TestWorkflowMutableState getCaller() {
      return caller;
    }
  }

  @Override
  public void requestCancelWorkflowExecution(
      RequestCancelWorkflowExecutionRequest cancelRequest,
      Optional<CancelExternalWorkflowExecutionCallerInfo> callerInfo) {
    lock.lock();
    try {
      if (isTerminalState()) {
        return;
      }
      update(
          ctx -> {
            workflow.action(StateMachines.Action.REQUEST_CANCELLATION, ctx, cancelRequest, 0);
            scheduleWorkflowTask(ctx);
          });
      if (callerInfo.isPresent()) {
        CancelExternalWorkflowExecutionCallerInfo ci = callerInfo.get();
        ExternalWorkflowExecutionCancelRequestedEventAttributes a =
            ExternalWorkflowExecutionCancelRequestedEventAttributes.newBuilder()
                .setInitiatedEventId(ci.getExternalInitiatedEventId())
                .setWorkflowExecution(executionId.getExecution())
                .setNamespace(ci.getNamespace())
                .build();
        ForkJoinPool.commonPool()
            .execute(
                () -> {
                  try {
                    ci.getCaller().reportCancelRequested(a);
                  } catch (StatusRuntimeException e) {
                    // NOT_FOUND is expected as the parent might just close by now.
                    if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                      log.error("Failure reporting external cancellation requested", e);
                    }
                  } catch (Throwable e) {
                    log.error("Failure reporting external cancellation requested", e);
                  }
                });
      }
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void terminateWorkflowExecution(TerminateWorkflowExecutionRequest request) {
    update(
        ctx -> {
          workflow.action(Action.TERMINATE, ctx, request, 0);
          workflowTaskStateMachine.getData().workflowCompleted = true;
          processWorkflowCompletionCallbacks(ctx);
          releaseOutstandingWorkflowTaskTimeSkippingLock(ctx);
          releaseInitiatedActivityTimeSkippingLocks(ctx);
          releaseInitiatedSignalExternalTimeSkippingLocks(ctx);
        });
  }

  @Override
  public QueryWorkflowResponse query(QueryWorkflowRequest queryRequest, long timeoutMs) {
    WorkflowExecutionStatus status = getWorkflowExecutionStatus();
    if (status != WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING) {
      boolean rejectNotOpen =
          queryRequest.getQueryRejectCondition()
              == QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_OPEN;
      boolean rejectNotCompletedCleanly =
          queryRequest.getQueryRejectCondition()
                  == QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_COMPLETED_CLEANLY
              && status != WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED;
      if (rejectNotOpen || rejectNotCompletedCleanly) {
        return QueryWorkflowResponse.newBuilder()
            .setQueryRejected(QueryRejected.newBuilder().setStatus(status))
            .build();
      }
    }
    lock.lock();
    boolean safeToDispatchDirectly =
        isTerminalState()
            || (workflowTaskStateMachine.getState() != State.INITIATED
                && workflowTaskStateMachine.getState() != State.STARTED);

    if (safeToDispatchDirectly) {
      return directQuery(queryRequest, timeoutMs);
    } else {
      return stronglyConsistentQuery(queryRequest, timeoutMs);
    }
  }

  private QueryWorkflowResponse directQuery(QueryWorkflowRequest queryRequest, long timeoutMs) {
    CompletableFuture<QueryWorkflowResponse> result = new CompletableFuture<>();
    try {
      QueryId queryId = new QueryId(executionId);
      PollWorkflowTaskQueueResponse.Builder task =
          PollWorkflowTaskQueueResponse.newBuilder()
              .setTaskToken(queryId.toBytes())
              .setWorkflowExecution(executionId.getExecution())
              .setWorkflowType(startRequest.getWorkflowType())
              .setQuery(queryRequest.getQuery())
              .setWorkflowExecutionTaskQueue(startRequest.getTaskQueue());
      TestWorkflowStore.TaskQueueId taskQueueId =
          new TestWorkflowStore.TaskQueueId(
              queryRequest.getNamespace(),
              stickyExecutionAttributes == null
                  ? startRequest.getTaskQueue().getName()
                  : stickyExecutionAttributes.getWorkerTaskQueue().getName());
      queries.put(queryId.getQueryId(), result);
      store.sendQueryTask(executionId, taskQueueId, task, getStartRequest().getPriority());
    } finally {
      lock.unlock(); // locked in the query method
    }
    try {
      return result.get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return QueryWorkflowResponse.getDefaultInstance();
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof StatusRuntimeException) {
        throw (StatusRuntimeException) cause;
      }
      throw Status.INTERNAL
          .withCause(cause)
          .withDescription(cause.getMessage())
          .asRuntimeException();
    } catch (TimeoutException e) {
      throw Status.DEADLINE_EXCEEDED
          .withCause(e)
          .withDescription("Query deadline of " + timeoutMs + " milliseconds exceeded")
          .asRuntimeException();
    }
  }

  static class ConsistentQuery {
    private final String key = UUID.randomUUID().toString();
    private final QueryWorkflowRequest request;
    private final CompletableFuture<QueryWorkflowResponse> result = new CompletableFuture<>();

    private ConsistentQuery(QueryWorkflowRequest request) {
      this.request = request;
    }

    public QueryWorkflowRequest getRequest() {
      return request;
    }

    public CompletableFuture<QueryWorkflowResponse> getResult() {
      return result;
    }

    public String getKey() {
      return key;
    }

    @Override
    public String toString() {
      return "ConsistentQuery{"
          + "key='"
          + key
          + '\''
          + ", request="
          + request
          + ", result="
          + result
          + '}';
    }
  }

  static class UpdateWorkflowExecution {
    private final String id;
    private final UpdateWorkflowExecutionRequest request;
    private final CompletableFuture<Boolean> accepted = new CompletableFuture<>();
    private final CompletableFuture<Outcome> outcome = new CompletableFuture<>();

    private UpdateWorkflowExecution(UpdateWorkflowExecutionRequest request) {
      this.request = request;
      String updateId = request.getRequest().getMeta().getUpdateId();
      this.id = updateId.isEmpty() ? UUID.randomUUID().toString() : updateId;
    }

    public UpdateWorkflowExecutionRequest getRequest() {
      return request;
    }

    public CompletableFuture<Boolean> getAccepted() {
      return accepted;
    }

    public CompletableFuture<Outcome> getOutcome() {
      return outcome;
    }

    public String getId() {
      return id;
    }

    @Override
    public String toString() {
      return "UpdateWorkflowExecution{"
          + "id='"
          + id
          + '\''
          + ", request="
          + request
          + ", accepted="
          + accepted
          + ", outcome="
          + outcome
          + '}';
    }
  }

  static class UpdateHandle {
    private final String id;
    private final WorkflowExecution execution;
    private final CompletableFuture<Boolean> accepted;
    private final CompletableFuture<Outcome> outcome;

    private UpdateHandle(
        String id,
        WorkflowExecution execution,
        CompletableFuture<Boolean> accepted,
        CompletableFuture<Outcome> outcome) {
      this.id = id;
      this.execution = execution;
      this.accepted = accepted;
      this.outcome = outcome;
    }

    public Future<Boolean> getAccepted() {
      return accepted;
    }

    public Future<Outcome> getOutcome() {
      return outcome;
    }

    public Outcome getOutcomeNow() {
      try {
        return outcome.get();
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      } catch (ExecutionException e) {
        throw new RuntimeException(e);
      }
    }

    public UpdateWorkflowExecutionLifecycleStage waitForStage(
        UpdateWorkflowExecutionLifecycleStage stage, long timeout, TimeUnit unit)
        throws ExecutionException, InterruptedException, TimeoutException {
      switch (stage) {
        case UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED:
          break;
        case UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED:
          accepted.get(timeout, unit);
          break;
        case UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED:
          outcome.get(timeout, unit);
          break;
      }
      return getStage();
    }

    public UpdateWorkflowExecutionLifecycleStage getStage() {
      // A resolved outcome is terminal (a success result or a rejection/failure), so it always
      // means COMPLETED. Checking it first keeps stage derivation independent of the order in
      // which the `accepted` and `outcome` futures complete. The `accepted` future only
      // distinguishes ADMITTED from ACCEPTED.
      if (outcome.isDone()) {
        return UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
      } else if (accepted.isDone()) {
        return UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
      }
      return UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED;
    }

    public String getId() {
      return id;
    }

    public UpdateRef getRef() {
      return UpdateRef.newBuilder().setUpdateId(id).setWorkflowExecution(execution).build();
    }
  }

  private QueryWorkflowResponse stronglyConsistentQuery(
      QueryWorkflowRequest queryRequest, long timeoutMs) {
    ConsistentQuery consistentQuery = new ConsistentQuery(queryRequest);
    try {
      update(ctx -> workflowTaskStateMachine.action(Action.QUERY, ctx, consistentQuery, 0));
    } finally {
      // Locked in the query method
      lock.unlock();
    }
    CompletableFuture<QueryWorkflowResponse> result = consistentQuery.getResult();
    return getQueryWorkflowResponse(timeoutMs, result);
  }

  private QueryWorkflowResponse getQueryWorkflowResponse(
      long timeoutMs, CompletableFuture<QueryWorkflowResponse> result) {
    try {
      return result.get(timeoutMs, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return QueryWorkflowResponse.getDefaultInstance();
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof StatusRuntimeException) {
        throw (StatusRuntimeException) cause;
      }
      throw Status.INTERNAL
          .withCause(cause)
          .withDescription(cause.getMessage())
          .asRuntimeException();
    } catch (TimeoutException e) {
      result.cancel(true);
      throw Status.DEADLINE_EXCEEDED
          .withCause(e)
          .withDescription("query deadline exceeded")
          .asRuntimeException();
    }
  }

  @Override
  public void completeQuery(QueryId queryId, RespondQueryTaskCompletedRequest completeRequest) {
    CompletableFuture<QueryWorkflowResponse> result = queries.remove(queryId.getQueryId());
    if (result == null) {
      throw Status.NOT_FOUND
          .withDescription("Unknown query id: " + queryId.getQueryId())
          .asRuntimeException();
    }
    if (result.isCancelled()) {
      // query already timed out
      return;
    }
    switch (completeRequest.getCompletedType()) {
      case QUERY_RESULT_TYPE_ANSWERED:
        QueryWorkflowResponse response =
            QueryWorkflowResponse.newBuilder()
                .setQueryResult(completeRequest.getQueryResult())
                .build();
        result.complete(response);
        break;
      case QUERY_RESULT_TYPE_FAILED:
        StatusRuntimeException error =
            StatusUtils.newException(
                Status.INVALID_ARGUMENT.withDescription(completeRequest.getErrorMessage()),
                QueryFailedFailure.getDefaultInstance(),
                QueryFailedFailure.getDescriptor());
        result.completeExceptionally(error);
        break;
    }
  }

  @Override
  public DescribeWorkflowExecutionResponse describeWorkflowExecution() {
    lock.lock();
    try {
      // pendingActivityInfo and childWorkflows are mutable, so we take the lock
      // before constructing a snapshot to avoid read skew or ConcurrentModificationExceptions
      return describeWorkflowExecutionInsideLock();
    } finally {
      lock.unlock();
    }
  }

  private Memo getCurrentMemo() {
    return Memo.newBuilder().putAllFields(currentMemo).build();
  }

  private DescribeWorkflowExecutionResponse describeWorkflowExecutionInsideLock() {
    WorkflowExecutionConfig.Builder executionConfig =
        WorkflowExecutionConfig.newBuilder()
            .setTaskQueue(this.startRequest.getTaskQueue())
            .setWorkflowExecutionTimeout(this.startRequest.getWorkflowExecutionTimeout())
            .setWorkflowRunTimeout(this.startRequest.getWorkflowRunTimeout())
            .setDefaultWorkflowTaskTimeout(this.startRequest.getWorkflowTaskTimeout())
            .setUserMetadata(this.startRequest.getUserMetadata());

    GetWorkflowExecutionHistoryRequest getRequest =
        GetWorkflowExecutionHistoryRequest.newBuilder()
            .setNamespace(this.startRequest.getNamespace())
            .setExecution(this.executionId.getExecution())
            .build();
    List<HistoryEvent> fullHistory =
        store
            .getWorkflowExecutionHistory(this.executionId, getRequest, null)
            .getHistory()
            .getEventsList();

    WorkflowExecutionInfo.Builder executionInfo = WorkflowExecutionInfo.newBuilder();
    executionInfo
        .setExecution(this.executionId.getExecution())
        .setType(this.getStartRequest().getWorkflowType())
        .setMemo(this.getCurrentMemo())
        // No setAutoResetPoints - the test environment doesn't support that feature
        .setSearchAttributes(visibilityStore.getSearchAttributesForExecution(executionId))
        .setStatus(this.getWorkflowExecutionStatus())
        .setRootExecution(this.getRoot().getExecutionId().getExecution())
        .setHistoryLength(fullHistory.size())
        .setTaskQueue(this.getStartRequest().getTaskQueue().getName());

    populateWorkflowExecutionInfoFromHistory(executionInfo, fullHistory);

    this.parent.ifPresent(
        p ->
            executionInfo
                .setParentNamespaceId(p.getExecutionId().getNamespace())
                .setParentExecution(p.getExecutionId().getExecution()));

    List<CallbackInfo> callbacks =
        this.completionCallbacks.stream()
            .map(TestWorkflowMutableStateImpl::constructCallbackInfo)
            .collect(Collectors.toList());

    List<PendingActivityInfo> pendingActivities =
        this.activities.values().stream()
            .filter(sm -> !isTerminalState(sm.getState()))
            .map(TestWorkflowMutableStateImpl::constructPendingActivityInfo)
            .collect(Collectors.toList());

    List<PendingNexusOperationInfo> pendingNexusOperations =
        this.nexusOperations.values().stream()
            .filter(sm -> !isTerminalState(sm.getState()))
            .map(TestWorkflowMutableStateImpl::constructPendingNexusOperationInfo)
            .collect(Collectors.toList());

    List<PendingChildExecutionInfo> pendingChildren =
        this.childWorkflows.values().stream()
            .filter(sm -> !isTerminalState(sm.getState()))
            .map(TestWorkflowMutableStateImpl::constructPendingChildExecutionInfo)
            .collect(Collectors.toList());

    WorkflowExecutionExtendedInfo.Builder extendedInfo = WorkflowExecutionExtendedInfo.newBuilder();
    extendedInfo.putAllRequestIdInfos(
        this.requestIdInfos.entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    e ->
                        e.getValue().toBuilder()
                            .setEventId(e.getValue().getBuffered() ? 0 : e.getValue().getEventId())
                            .build())));

    return DescribeWorkflowExecutionResponse.newBuilder()
        .setExecutionConfig(executionConfig)
        .setWorkflowExecutionInfo(executionInfo)
        .addAllPendingActivities(pendingActivities)
        .addAllPendingNexusOperations(pendingNexusOperations)
        .addAllPendingChildren(pendingChildren)
        .addAllCallbacks(callbacks)
        .setWorkflowExtendedInfo(extendedInfo)
        .build();
  }

  private static PendingChildExecutionInfo constructPendingChildExecutionInfo(
      StateMachine<ChildWorkflowData> sm) {
    ChildWorkflowData data = sm.getData();
    PendingChildExecutionInfo.Builder builder =
        PendingChildExecutionInfo.newBuilder()
            .setWorkflowId(data.workflowId)
            .setWorkflowTypeName(data.workflowType);
    // These fields may not be set if the child workflow hasn't been started yet
    if (data.execution != null) {
      builder.setRunId(data.execution.getRunId());
    }
    if (data.initiatedEvent != null) {
      builder
          .setInitiatedId(data.initiatedEventId)
          .setParentClosePolicy(data.initiatedEvent.getParentClosePolicy());
    }
    return builder.build();
  }

  private static PendingActivityInfo constructPendingActivityInfo(
      StateMachine<ActivityTaskData> sm) {
    // Working on this code? Read StateMachines.scheduleActivityTask to get answers to questions
    // like 'why does some of the information come from the scheduledEvent?'
    ActivityTaskData activityTaskData = sm.getData();

    State state = sm.getState();
    PendingActivityInfo.Builder builder = PendingActivityInfo.newBuilder();

    // The oddballs - these don't obviously come from any one part of the structure
    builder.setState(computeActivityState(state, activityTaskData));
    if (activityTaskData.identity != null) {
      builder.setLastWorkerIdentity(activityTaskData.identity);
    }

    if (activityTaskData.lastAttemptCompleteTime != null) {
      builder.setLastAttemptCompleteTime(activityTaskData.lastAttemptCompleteTime);
    }

    // Some ids are only present in the schedule event...
    if (activityTaskData.scheduledEvent != null) {
      populatePendingActivityInfoFromScheduledEvent(builder, activityTaskData.scheduledEvent);
    }

    // A few bits of timing are only present on the poll response...
    if (activityTaskData.activityTask != null) {
      PollActivityTaskQueueResponseOrBuilder pollResponse = activityTaskData.activityTask.getTask();
      populatePendingActivityInfoFromPollResponse(builder, pollResponse);
    }

    // Heartbeat details are housed directly in the activityTaskData
    populatePendingActivityInfoFromHeartbeatDetails(builder, activityTaskData);

    // Retry data is housed under .retryState
    if (activityTaskData.retryState != null) {
      populatePendingActivityInfoFromRetryData(builder, activityTaskData.retryState);
    }

    return builder.build();
  }

  // Mimics golang in HistoryEngine.DescribeWorkflowExecution. Note that this only covers pending
  // states, so there's quite a bit of state-space that doesn't need to be mapped.
  private static PendingActivityState computeActivityState(
      State state, ActivityTaskData pendingActivity) {
    if (state == State.CANCELLATION_REQUESTED) {
      return PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED;
    } else if (pendingActivity.startedEvent != null) {
      return PendingActivityState.PENDING_ACTIVITY_STATE_STARTED;
    } else {
      return PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED;
    }
  }

  private static void populatePendingActivityInfoFromScheduledEvent(
      PendingActivityInfo.Builder builder, ActivityTaskScheduledEventAttributes scheduledEvent) {
    builder
        .setActivityId(scheduledEvent.getActivityId())
        .setActivityType(scheduledEvent.getActivityType());
  }

  private static void populatePendingActivityInfoFromPollResponse(
      PendingActivityInfo.Builder builder, PollActivityTaskQueueResponseOrBuilder task) {
    builder.setScheduledTime(task.getScheduledTime());
    builder.setLastStartedTime(task.getStartedTime());
  }

  private static void populatePendingActivityInfoFromHeartbeatDetails(
      PendingActivityInfo.Builder builder, ActivityTaskData activityTaskData) {
    if (activityTaskData.lastHeartbeatTime > 0) {
      // This may overwrite the heartbeat time we just set - that's fine
      builder.setLastHeartbeatTime(Timestamps.fromMillis(activityTaskData.lastHeartbeatTime));

      if (activityTaskData.heartbeatDetails != null) {
        builder.setHeartbeatDetails(activityTaskData.heartbeatDetails);
      }
    }
  }

  private static void populatePendingActivityInfoFromRetryData(
      PendingActivityInfo.Builder builder, TestServiceRetryState retryState) {
    builder.setAttempt(retryState.getAttempt());
    builder.setExpirationTime(retryState.getExpirationTime());
    retryState.getPreviousRunFailure().ifPresent(builder::setLastFailure);

    RetryPolicy retryPolicy =
        Preconditions.checkNotNull(
            retryState.getRetryPolicy(), "retryPolicy should always be present");
    builder.setMaximumAttempts(retryPolicy.getMaximumAttempts());
  }

  private static PendingNexusOperationInfo constructPendingNexusOperationInfo(
      StateMachine<NexusOperationData> sm) {
    NexusOperationData data = sm.getData();
    PendingNexusOperationInfo.Builder builder =
        PendingNexusOperationInfo.newBuilder()
            .setEndpoint(data.scheduledEvent.getEndpoint())
            .setService(data.scheduledEvent.getService())
            .setOperation(data.scheduledEvent.getOperation())
            .setOperationToken(data.operationToken)
            .setScheduledEventId(data.scheduledEventId)
            .setScheduleToCloseTimeout(data.scheduledEvent.getScheduleToCloseTimeout())
            .setState(convertNexusOperationState(sm.getState(), data))
            .setAttempt(data.getAttempt());
    if (data.lastAttemptCompleteTime != null) {
      builder.setLastAttemptCompleteTime(data.lastAttemptCompleteTime);
    }
    if (data.nextAttemptScheduleTime != null) {
      builder.setNextAttemptScheduleTime(data.nextAttemptScheduleTime);
    }

    data.retryState.getPreviousRunFailure().ifPresent(builder::setLastAttemptFailure);

    if (data.nexusTask.getTask().getRequest().hasCancelOperation()) {
      NexusOperationCancellationInfo.Builder cancelInfo =
          NexusOperationCancellationInfo.newBuilder()
              .setRequestedTime(data.cancelRequestedTime)
              .setState(convertNexusOperationCancellationState(sm.getState(), data))
              .setAttempt(data.getAttempt())
              .setLastAttemptCompleteTime(data.lastAttemptCompleteTime)
              .setNextAttemptScheduleTime(data.nextAttemptScheduleTime);
      data.retryState.getPreviousRunFailure().ifPresent(cancelInfo::setLastAttemptFailure);
      builder.setCancellationInfo(cancelInfo);
    }

    return builder.build();
  }

  private static PendingNexusOperationState convertNexusOperationState(
      State state, NexusOperationData data) {
    // Terminal states have already been filtered out, so only handle pending states.
    if (data.isBackingOff) {
      return PendingNexusOperationState.PENDING_NEXUS_OPERATION_STATE_BACKING_OFF;
    }
    switch (state) {
      case INITIATED:
        return PendingNexusOperationState.PENDING_NEXUS_OPERATION_STATE_SCHEDULED;
      case STARTED:
        return PendingNexusOperationState.PENDING_NEXUS_OPERATION_STATE_STARTED;
      default:
        return PendingNexusOperationState.PENDING_NEXUS_OPERATION_STATE_UNSPECIFIED;
    }
  }

  private static NexusOperationCancellationState convertNexusOperationCancellationState(
      State state, NexusOperationData data) {
    // Terminal states have already been filtered out, so only handle pending states.
    if (data.isBackingOff) {
      return NexusOperationCancellationState.NEXUS_OPERATION_CANCELLATION_STATE_BACKING_OFF;
    }
    if (state == State.INITIATED) {
      return NexusOperationCancellationState.NEXUS_OPERATION_CANCELLATION_STATE_SCHEDULED;
    }
    return NexusOperationCancellationState.NEXUS_OPERATION_CANCELLATION_STATE_UNSPECIFIED;
  }

  private static CallbackInfo constructCallbackInfo(Callback completionCallback) {
    // Currently we only support completion callbacks and the test server implementation assumes
    // that callbacks are always delivered successfully upon workflow completion. So we are not
    // currently setting state or attempt related fields.
    return CallbackInfo.newBuilder()
        .setCallback(completionCallback)
        .setTrigger(
            CallbackInfo.Trigger.newBuilder()
                .setWorkflowClosed(CallbackInfo.WorkflowClosed.getDefaultInstance()))
        .build();
  }

  private static void populateWorkflowExecutionInfoFromHistory(
      WorkflowExecutionInfo.Builder executionInfo, List<HistoryEvent> fullHistory) {
    getStartEvent(fullHistory)
        .ifPresent(
            startEvent -> {
              Timestamp startTime = startEvent.getEventTime();
              executionInfo.setStartTime(startEvent.getEventTime());

              WorkflowExecutionStartedEventAttributes attribute =
                  startEvent.getWorkflowExecutionStartedEventAttributes();
              if (attribute.hasFirstWorkflowTaskBackoff()) {
                executionInfo.setExecutionTime(
                    Timestamps.add(
                        startTime,
                        startEvent
                            .getWorkflowExecutionStartedEventAttributes()
                            .getFirstWorkflowTaskBackoff()));
              } else {
                // Some (most) workflows don't have firstWorkflowTaskBackoff.
                executionInfo.setExecutionTime(startTime);
              }
              executionInfo.setFirstRunId(attribute.getFirstExecutionRunId());

              getCompletionEvent(fullHistory)
                  .ifPresent(
                      completionEvent -> {
                        executionInfo.setExecutionDuration(
                            Timestamps.between(startTime, completionEvent.getEventTime()));
                        executionInfo.setCloseTime(completionEvent.getEventTime());
                      });
            });
  }

  // Has an analog in the golang codebase: MutableState.GetStartEvent(). This could become public
  // if needed.
  private static Optional<HistoryEvent> getStartEvent(List<HistoryEvent> history) {
    if (history.size() == 0) {
      // It's theoretically possible for the TestWorkflowMutableState to exist, but
      // for the history to still be empty. This is the case between construction and
      // the ctx.commitChanges at the end of startWorkflow.
      return Optional.empty();
    }

    HistoryEvent firstEvent = history.get(0);

    // This is true today (see StateMachines.startWorkflow), even in the signalWithStartCase (signal
    // is the _second_ event). But if it becomes untrue in the future, we'd rather fail than lie.
    Preconditions.checkState(
        firstEvent.getEventType() == EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        "The first event in a workflow's history should be %s, but was %s",
        EVENT_TYPE_WORKFLOW_EXECUTION_STARTED.name(),
        firstEvent.getEventType().name());

    return Optional.of(firstEvent);
  }

  // Has an analog in the golang codebase: MutableState.GetCompletionEvent(). This could become
  // public if needed.
  private static Optional<HistoryEvent> getCompletionEvent(List<HistoryEvent> history) {
    HistoryEvent lastEvent = history.get(history.size() - 1);

    if (WorkflowExecutionUtils.isWorkflowExecutionClosedEvent(lastEvent)) {
      return Optional.of(lastEvent);
    } else {
      return Optional.empty();
    }
  }

  private void addExecutionSignaledEvent(
      RequestContext ctx, SignalWorkflowExecutionRequest signalRequest) {
    WorkflowExecutionSignaledEventAttributes.Builder a =
        WorkflowExecutionSignaledEventAttributes.newBuilder()
            .setIdentity(signalRequest.getIdentity())
            .setInput(signalRequest.getInput())
            .setSignalName(signalRequest.getSignalName());

    HistoryEvent.Builder event =
        HistoryEvent.newBuilder()
            .setEventType(EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
            .setWorkflowExecutionSignaledEventAttributes(a);

    if (signalRequest.getLinksCount() > 0) {
      event.addAllLinks(signalRequest.getLinksList());
    }

    ctx.addEvent(event.build());
  }

  private void addExecutionSignaledByExternalEvent(
      RequestContext ctx, SignalExternalWorkflowExecutionCommandAttributes d) {
    WorkflowExecutionSignaledEventAttributes.Builder a =
        WorkflowExecutionSignaledEventAttributes.newBuilder()
            .setInput(d.getInput())
            .setSignalName(d.getSignalName());
    HistoryEvent executionSignaled =
        HistoryEvent.newBuilder()
            .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
            .setWorkflowExecutionSignaledEventAttributes(a)
            .build();
    ctx.addEvent(executionSignaled);
  }

  private void addWorkflowExecutionOptionsUpdatedEvent(
      RequestContext ctx, String requestId, List<Callback> completionCallbacks, List<Link> links) {
    HistoryEvent.Builder event =
        HistoryEvent.newBuilder()
            .setWorkerMayIgnore(true)
            .setEventType(EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED);

    WorkflowExecutionOptionsUpdatedEventAttributes.Builder attrs =
        WorkflowExecutionOptionsUpdatedEventAttributes.newBuilder();
    if (requestId != null) {
      attrs.setAttachedRequestId(requestId);
      this.attachRequestId(requestId, event.getEventType(), BUFFERED_EVENT_ID);
    }
    if (completionCallbacks != null) {
      attrs.addAllAttachedCompletionCallbacks(completionCallbacks);
      this.completionCallbacks.addAll(completionCallbacks);
    }

    event.setWorkflowExecutionOptionsUpdatedEventAttributes(attrs);
    if (links != null) {
      event.addAllLinks(links);
    }
    ctx.addEvent(event.build());
  }

  private StateMachine<ActivityTaskData> getPendingActivityById(String activityId) {
    Long scheduledEventId = activityById.get(activityId);
    if (scheduledEventId == null) {
      throw Status.NOT_FOUND
          .withDescription(
              "cannot find pending activity with ActivityID "
                  + activityId
                  + ", check workflow execution history for more details")
          .asRuntimeException();
    }
    return getPendingActivityByScheduledEventId(scheduledEventId);
  }

  private void removeActivity(long scheduledEventId) {
    StateMachine<ActivityTaskData> activity = activities.remove(scheduledEventId);
    if (activity == null) {
      return;
    }
    activityById.remove(activity.getData().scheduledEvent.getActivityId());
  }

  private StateMachine<ActivityTaskData> getPendingActivityByScheduledEventId(
      long scheduledEventId) {
    StateMachine<ActivityTaskData> activity = activities.get(scheduledEventId);
    if (activity == null) {
      throw Status.NOT_FOUND
          .withDescription("unknown activity with scheduledEventId: " + scheduledEventId)
          .asRuntimeException();
    }
    return activity;
  }

  private StateMachine<NexusOperationData> getPendingNexusOperation(long scheduledEventId) {
    StateMachine<NexusOperationData> operation = nexusOperations.get(scheduledEventId);
    if (operation == null) {
      throw Status.NOT_FOUND
          .withDescription("unknown Nexus operation with scheduledEventId: " + scheduledEventId)
          .asRuntimeException();
    }
    return operation;
  }

  private StateMachine<ChildWorkflowData> getChildWorkflow(long initiatedEventId) {
    StateMachine<ChildWorkflowData> child = childWorkflows.get(initiatedEventId);
    if (child == null) {
      throw Status.INTERNAL
          .withDescription("unknown initiatedEventId: " + initiatedEventId)
          .asRuntimeException();
    }
    return child;
  }

  /**
   * @throws StatusRuntimeException if the activity state is allowing heartbeats and other updates
   *     from the activity worker
   */
  private void throwIfActivityNotInFlightState(StateMachines.State activityState) {
    switch (activityState) {
      case STARTED:
      case CANCELLATION_REQUESTED:
        return;
      default:
        throw Status.NOT_FOUND
            .withDescription("Activity is in " + activityState + "  state")
            .asRuntimeException();
    }
  }

  private void throwIfTaskTokenDoesntMatch(ByteString taskToken, ActivityTaskData data) {
    if (!taskToken.isEmpty()) {
      ActivityTaskToken activityTaskToken = ActivityTaskToken.fromBytes(taskToken);
      if (activityTaskToken.getAttempt() != data.getAttempt()
          || activityTaskToken.getScheduledEventId() != data.scheduledEventId) {
        throw Status.NOT_FOUND
            .withDescription(
                "invalid activityID or activity already timed out or invoking workflow is completed")
            .asRuntimeException();
      }
    }
  }

  private boolean operationInFlight(StateMachines.State operationState) {
    switch (operationState) {
      case INITIATED:
      case STARTED:
      case CANCELLATION_REQUESTED:
        return true;
      default:
        log.warn("skipping Nexus task for operation that is not in flight");
        return false;
    }
  }

  @Override
  public boolean validateOperationTaskToken(NexusTaskToken tt) {
    NexusOperationData data =
        getPendingNexusOperation(tt.getOperationRef().getScheduledEventId()).getData();
    if (tt.getAttempt() != data.getAttempt()) {
      log.warn(
          "skipping outdated Nexus task with mismatched attempt count. provided={} expected={}",
          tt.getAttempt(),
          data.getAttempt());
      return false;
    }
    if (tt.getOperationRef().getScheduledEventId() != data.scheduledEventId) {
      log.warn(
          "skipping outdated Nexus task with mismatched scheduledEventId. provided={} expected={}",
          tt.getOperationRef().getScheduledEventId(),
          data.getAttempt());
      return false;
    }
    if (!tt.isCancel() && data.nexusTask.getTask().getRequest().hasCancelOperation()) {
      log.warn("skipping outdated Nexus task. expected a cancel operation request");
      return false;
    }
    return true;
  }

  @Override
  public NexusOperationScheduledEventAttributes getNexusOperationScheduledEventAttributes(
      long scheduledEventId) {
    StateMachine<NexusOperationData> operation = getPendingNexusOperation(scheduledEventId);
    return operation.getData().scheduledEvent;
  }

  @Override
  public boolean isNexusOperationStarted(long scheduledEventId) {
    StateMachine<NexusOperationData> operation = getPendingNexusOperation(scheduledEventId);
    // Operation is considered started if it has an operation token
    return !operation.getData().operationToken.isEmpty();
  }

  private boolean isTerminalState(State workflowState) {
    return workflowState == State.COMPLETED
        || workflowState == State.TIMED_OUT
        || workflowState == State.FAILED
        || workflowState == State.CANCELED
        || workflowState == State.TERMINATED
        || workflowState == State.CONTINUED_AS_NEW;
  }

  @Override
  public List<Callback> getCompletionCallbacks() {
    return completionCallbacks;
  }

  @Override
  public void updateRequestIdToEventId(Map<String, RequestIdInfo> requestIdToEventId) {
    requestIdInfos.putAll(requestIdToEventId);
  }
}
