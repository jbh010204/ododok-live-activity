package com.shamrock.ododok.liveactivity;

import com.shamrock.ododok.push.ApnsSendResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.lang.management.ManagementFactory;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 분당 Live Activity 발송이 어디서 시간을 쓰는지 가른다. 틱 전체 시간, 틱당 대상 수, 틱 동안 쓴 프로세스 CPU,
 * 사용자 한 명의 단계별 시간(DB 판정·레디스 리스·APNs·결과 반영·다음 경계 저장)을 기록한다.
 * 태그 값은 고정된 목록만 쓴다 — 사용자 ID는 태그가 아니라 느린 처리 로그로 남긴다.
 */
@Component
class MealLiveActivityMetrics {

    static final String DISPATCH_DURATION = "ododok.live_activity.dispatch.duration";
    static final String DISPATCH_USERS = "ododok.live_activity.dispatch.users";
    static final String USER_DURATION = "ododok.live_activity.user.duration";
    static final String LAST_COMPLETED = "ododok.live.activity.dispatch.last.completed.epoch.seconds";
    static final String DISPATCH_CPU = "ododok.live_activity.dispatch.cpu";
    static final String APNS_RESULTS = "ododok.live_activity.apns.results";

    /// 누가 이 사용자 처리를 불렀나. 분당 스윕과 이벤트 즉시 재판정은 부하 모양이 달라 섞어 보면 안 된다.
    enum Trigger {
        SWEEP,
        EVENT;

        String tag() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /// 사용자 한 명을 처리하는 단계. DB 읽기·쓰기와 외부 호출을 따로 보려고 나눈다. LEASE는 획득과 해제 호출을 모두 담는다.
    enum Stage {
        PLAN,
        LEASE,
        APNS,
        APPLY,
        SETTLE;

        String tag() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    private final MeterRegistry registry;
    private final AtomicLong lastCompletedEpochSeconds = new AtomicLong();

    MealLiveActivityMetrics(MeterRegistry registry) {
        this.registry = registry;
        // 0은 이 프로세스에서 정상 완료한 스윕이 아직 없다는 뜻이다.
        Gauge.builder(LAST_COMPLETED, lastCompletedEpochSeconds, AtomicLong::get).register(registry);
    }

    /// 틱 하나의 시작 시각과 시작 시점의 프로세스 CPU 누적 시간. CPU를 읽지 못하는 JVM이면 {@code startCpuNanos}가 -1이다.
    record Tick(Timer.Sample sample, long startCpuNanos) {
    }

    Tick startDispatch() {
        return new Tick(Timer.start(registry), processCpuNanos());
    }

    /// 끝난 틱 하나의 걸린 시간과 그동안 늘어난 프로세스 CPU 시간(나노초). CPU를 읽지 못했으면 {@code cpuNanos}가 -1이다.
    record TickUsage(long elapsedNanos, long cpuNanos) {
    }

    /// 예외로 멈춘 틱은 {@code outcome=error}로 따로 남긴다. 부분 처리 인원과 짧은 시간이 정상 틱 분포에 섞이지 않게 하려는 것이다.
    TickUsage dispatchCompleted(Tick tick, int users, boolean completed) {
        String outcome = completed ? "success" : "error";
        Timer duration = Timer.builder(DISPATCH_DURATION)
                .tag("outcome", outcome)
                .register(registry);
        long elapsedNanos = tick.sample().stop(duration);
        DistributionSummary.builder(DISPATCH_USERS).tag("outcome", outcome).register(registry).record(users);
        long cpuNanos = recordCpu(tick, outcome);
        if (completed) {
            lastCompletedEpochSeconds.set(TimeUnit.MILLISECONDS.toSeconds(registry.config().clock().wallTime()));
        }
        return new TickUsage(elapsedNanos, cpuNanos);
    }

    /**
     * 틱 동안 늘어난 프로세스 CPU 시간(초)을 남긴다. 동시성 상한을 정하는
     * "CPU 할당량 × 목표 사용률 × (1 + 대기 ÷ 계산)" 식의 계산 시간(사용자 한 명의 CPU 비용)을 내는 원자료다.
     *
     * 스레드별 CPU 시간({@code ThreadMXBean})은 가상 스레드에서 -1을 돌려줘 쓸 수 없다. 그래서 프로세스 전체의
     * 증가분을 쓴다. 여기에는 같은 시각의 API 요청·GC·JIT·이벤트 재판정이 함께 잡힌다. 그래서 합 ÷ 합으로 나누면
     * 대상이 적은 틱에서 배경 CPU가 값을 부풀린다. 틱 로그(대상 수·CPU)로 "CPU = 배경 + 1인당 × 대상 수"를
     * 회귀해 기울기를 1인당 CPU로 쓴다.
     */
    private long recordCpu(Tick tick, String outcome) {
        long now = processCpuNanos();
        if (tick.startCpuNanos() < 0 || now < 0) {
            return -1;
        }
        long cpuNanos = now - tick.startCpuNanos();
        double cpuSeconds = cpuNanos / 1_000_000_000d;
        DistributionSummary.builder(DISPATCH_CPU)
                .baseUnit("seconds")
                .tag("outcome", outcome)
                .register(registry)
                .record(cpuSeconds);
        return cpuNanos;
    }

    private static long processCpuNanos() {
        if (ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os) {
            return os.getProcessCpuTime();
        }
        return -1;
    }

    /// APNs가 카드 푸시 한 건을 어떻게 받았는지 센다. "보낼 카드가 있는데 한 건도 받지 않음" 경보가 이 값을 본다.
    void apnsResult(ApnsSendResult.Status status) {
        Counter.builder(APNS_RESULTS)
                .tag("result", status.name().toLowerCase(Locale.ROOT))
                .register(registry)
                .increment();
    }

    /// {@code kind}는 APNS 단계에서만 의미가 있다. 나머지 단계는 null로 넘겨 {@code event=none}이 된다.
    void stage(Trigger trigger, Stage stage, MealLiveActivityPushAction.Kind kind, long elapsedNanos) {
        Timer.builder(USER_DURATION)
                .tag("trigger", trigger.tag())
                .tag("stage", stage.tag())
                .tag("event", kind == null ? "none" : kind.name().toLowerCase(Locale.ROOT))
                .register(registry)
                .record(elapsedNanos, TimeUnit.NANOSECONDS);
    }
}
