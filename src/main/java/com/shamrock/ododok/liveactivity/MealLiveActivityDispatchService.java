package com.shamrock.ododok.liveactivity;

import com.shamrock.ododok.liveactivity.MealLiveActivityMetrics.Stage;
import com.shamrock.ododok.liveactivity.MealLiveActivityMetrics.Trigger;
import com.shamrock.ododok.push.ApnsSendResult;
import com.shamrock.ododok.push.LiveActivityPushSender;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * 끼니 리마인더 Live Activity 디스패처. 사용자마다 "지금 있어야 할 상태"와 "마지막으로 보낸 상태"를
 * 비교해 달라진 사람에게만 start/update/end를 보낸다. 판정과 결과 저장은 짧은 트랜잭션 안에서 하고
 * APNs 호출은 그 밖에서 한다 — 네트워크 시간만큼 DB 커넥션을 잡지 않기 위해서다.
 */
@Service
@RequiredArgsConstructor
class MealLiveActivityDispatchService {

    private static final Logger log = LoggerFactory.getLogger(MealLiveActivityDispatchService.class);
    /// 한 사용자 처리가 이보다 오래 걸리면 단계별 시간을 로그로 남긴다. 메트릭은 사용자를 구분하지 않기 때문이다.
    private static final Duration SLOW_USER = Duration.ofSeconds(1);

    private final MealLiveActivityRepository repository;
    private final MealLiveActivityTransaction transaction;
    private final LiveActivityPushSender pushSender;
    private final MealLiveActivityLease lease;
    private final MealLiveActivityMetrics metrics;
    private final MealLiveActivitySweepExecutor sweepExecutor;

    /**
     * 분당 스윕. 지금 지면이 바뀔 때가 된 사용자만 읽는다 — 전체 사용자를 훑지 않는다.
     * 사용자는 {@link MealLiveActivitySweepExecutor}가 정한 수만큼 동시에 처리한다. 한 명 처리는 대부분
     * APNs 응답 대기라 겹쳐서 기다린다. 한 사용자 안의 전송 순서와 트랜잭션 경계는 그대로다.
     */
    MealLiveActivityDispatchSummary dispatch(Instant now) {
        MealLiveActivityMetrics.Tick tick = metrics.startDispatch();
        MealLiveActivityMetrics.TickUsage usage;
        int users = 0;
        int pushed = 0;
        boolean completed = false;
        try {
            List<UUID> due = repository.findDueUserIds(now);
            users = due.size();
            MealLiveActivitySweepExecutor.Outcome outcome =
                    sweepExecutor.runAll(due, userId -> dispatchForUser(userId, now, Trigger.SWEEP));
            pushed = outcome.pushed();
            completed = outcome.failed() == 0;
        } finally {
            usage = metrics.dispatchCompleted(tick, users, completed);
        }
        logTick(users, pushed, completed, usage);
        return new MealLiveActivityDispatchSummary(users, pushed);
    }

    /**
     * 대상이 있던 틱마다 한 줄을 남긴다. 1인당 CPU를 "CPU = 배경 + 1인당 × 대상 수"로 회귀하려면 집계 메트릭이
     * 아니라 틱 단위 원자료가 필요하다. 보낸 것 없이 판정만 한 틱도 CPU를 쓰므로 함께 남긴다.
     * cpuMs = -1 은 이 JVM에서 프로세스 CPU를 읽지 못했다는 뜻이다.
     */
    private void logTick(int users, int pushed, boolean completed, MealLiveActivityMetrics.TickUsage usage) {
        if (users == 0) {
            return;
        }
        long elapsedMillis = Duration.ofNanos(usage.elapsedNanos()).toMillis();
        long cpuMillis = usage.cpuNanos() < 0
                ? -1
                : Duration.ofNanos(usage.cpuNanos()).toMillis();
        log.info("live activity dispatch: users={} pushed={} completed={} elapsedMs={} cpuMs={}",
                users,
                pushed,
                completed,
                elapsedMillis,
                cpuMillis);
    }

    /**
     * 한 사용자를 판정하고 필요한 푸시를 보낸다. 토큰 등록·해제, 끼니 설정 변경, 식사 기록처럼 지면이
     * 바뀔 만한 일이 생기면 그 자리에서 부른다 — 그래야 다음 경계(next_due_at)가 함께 당겨진다.
     * 발송 전에 리스를 잡아 여러 인스턴스가 같은 분에 돌아도 한 곳만 보낸다. 리스는 레디스에 있고
     * next_due_at 은 건드리지 않는다 — 전송이 실패해도 경계가 그대로라 다음 틱이 다시 집는다.
     */
    int dispatchForUser(UUID userId, Instant now) {
        return dispatchForUser(userId, now, Trigger.EVENT);
    }

    private int dispatchForUser(UUID userId, Instant now, Trigger trigger) {
        StageTimer timer = new StageTimer(trigger);
        try {
            Plan plan = timer.measure(Stage.PLAN, null, () -> transaction.plan(userId, now));
            if (!plan.found()) {
                return 0; // 행이 없다.
            }
            if (!timer.measure(Stage.LEASE, null, () -> lease.acquire(userId))) {
                return 0; // 다른 인스턴스가 이 사용자를 처리 중이다.
            }
            try {
                return pushAll(userId, plan, now, timer);
            } finally {
                timer.run(Stage.LEASE, () -> lease.release(userId));
            }
        } finally {
            timer.logIfSlow(userId);
        }
    }

    /**
     * 사용자가 방금 카드를 지웠다. 다음에 이 사용자를 볼 시각만 다시 잡고, 이 자리에서 카드를 열지는
     * 않는다 — 판정은 돌리되 그 결과의 발송 목록을 쓰지 않는다.
     *
     * 판정을 그대로 재사용하는 이유는 경계 계산이 한 곳에만 있어야 하기 때문이다. 여기서 "다음 끼니
     * 전이" 를 따로 계산하면 슬롯·기록·수명 한도를 모두 고려한 {@code plan} 의 규칙과 갈라지고,
     * 두 계산이 어긋나는 순간 그 사용자는 스윕에서 사라진다.
     *
     * 리스를 잡지 않는다. 보내는 것이 없으므로 다른 인스턴스와 겹쳐도 같은 값을 두 번 쓸 뿐이다.
     */
    void rescheduleAfterDismiss(UUID userId, Instant now) {
        Plan plan = transaction.plan(userId, now);
        if (!plan.found()) {
            return; // 행이 없다.
        }
        log.debug("LA dismiss 재예약 user={} 다음={}", userId, plan.nextDueAt());
        transaction.settle(userId, plan.nextDueAt(), now);
    }

    private int pushAll(UUID userId, Plan plan, Instant now, StageTimer timer) {
        int pushed = 0;
        boolean transientFailure = false;
        for (MealLiveActivityPushAction action : plan.actions()) {
            ApnsSendResult result = action.needsPush()
                    ? timer.measure(Stage.APNS, action.kind(), () -> pushSender.sendLiveActivity(action.push()))
                    : ApnsSendResult.accepted();
            if (action.needsPush()) {
                metrics.apnsResult(result.status());
                if (result.isAccepted()) {
                    pushed++;
                }
            }
            transientFailure |= result.status() == ApnsSendResult.Status.ERROR;
            timer.run(Stage.APPLY, () -> transaction.apply(userId, action, result, now));
        }
        if (transientFailure) {
            timer.run(Stage.SETTLE, () -> transaction.retryLater(userId, now));
        } else {
            timer.run(Stage.SETTLE, () -> transaction.settle(userId, plan.nextDueAt(), now));
        }
        return pushed;
    }

    /**
     * 사용자 한 명의 처리를 단계별로 잰다. 단계가 끝날 때마다 메트릭에 기록하고, 합계가 느리면 사용자와
     * 단계별 시간을 로그 한 줄로 남긴다. 한 번의 dispatchForUser 안에서만 쓰는 일회용이다.
     */
    private final class StageTimer {
        private final Trigger trigger;
        private final Map<Stage, Long> elapsedNanos = new EnumMap<>(Stage.class);

        StageTimer(Trigger trigger) {
            this.trigger = trigger;
        }

        <T> T measure(Stage stage, MealLiveActivityPushAction.Kind kind, Supplier<T> work) {
            long started = System.nanoTime();
            try {
                return work.get();
            } finally {
                long elapsed = System.nanoTime() - started;
                elapsedNanos.merge(stage, elapsed, Long::sum);
                metrics.stage(trigger, stage, kind, elapsed);
            }
        }

        void run(Stage stage, Runnable work) {
            measure(stage, null, () -> {
                work.run();
                return null;
            });
        }

        void logIfSlow(UUID userId) {
            long total = elapsedNanos.values().stream().mapToLong(Long::longValue).sum();
            if (total < SLOW_USER.toNanos()) {
                return;
            }
            StringBuilder stages = new StringBuilder();
            elapsedNanos.forEach((stage, nanos) ->
                    stages.append(' ').append(stage.tag()).append('=').append(Duration.ofNanos(nanos).toMillis()).append("ms"));
            log.warn("LA 느린 처리 user={} trigger={} total={}ms{}",
                    userId, trigger.tag(), Duration.ofNanos(total).toMillis(), stages);
        }
    }
}
