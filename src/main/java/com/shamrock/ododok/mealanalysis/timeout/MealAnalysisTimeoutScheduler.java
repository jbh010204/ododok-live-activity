package com.shamrock.ododok.mealanalysis.timeout;

import com.shamrock.ododok.mealanalysis.job.MealAnalysisJobExecutionTransaction;
import com.shamrock.ododok.mealjob.MealJobs;
import com.shamrock.ododok.mealjob.MealJobs.Job;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.shamrock.ododok.mealjob.MealJobs.Type.FOOD_OBSERVATION;

/**
 * API 서버에서 주기적으로 접수 후 제한 시간이 지난 사진 분석 작업을 실패 처리한다.
 * worker가 멈춰도 작업이 끝나지 않은 채 남지 않게 하고, 실패로 바꾼 작업이 있을 때만 알린다.
 * outbox relay와 같은 API 서버에서만 돈다. 여러 인스턴스가 함께 돌아도 행 잠금과 조건부 UPDATE로 한 번만 바뀐다.
 */
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(
        name = "ododok.meal-photo-analysis.pipeline.relay.enabled",
        havingValue = "true"
)
class MealAnalysisTimeoutScheduler {

    private static final Logger log = LoggerFactory.getLogger(MealAnalysisTimeoutScheduler.class);

    private final MealJobs jobs;
    private final MealAnalysisJobExecutionTransaction transaction;
    private final MealAnalysisTimeoutProperties properties;
    private final MealAnalysisTimeoutAlerts alerts;
    private final Clock clock;

    /**
     * 접수(created_at) 기준으로 제한 시간이 지난 미완료 작업만 FAILED(PROCESSING_TIMEOUT)로 바꾼다.
     * 조회와 실패 처리 사이에 끝난 작업은 건너뛴다. 실패 처리 뒤 도착한 worker 결과는 처리권이 없어 저장되지 않는다.
     */
    @Scheduled(
            fixedDelayString = "${ododok.meal-photo-analysis.timeout.check-interval:PT1M}",
            initialDelayString = "${ododok.meal-photo-analysis.timeout.check-interval:PT1M}"
    )
    void expireStalledJobs() {
        // 1) 접수 후 제한 시간이 지난 미완료 작업을 오래된 순서로 고른다.
        Instant now = clock.instant();
        Instant createdBefore = now.minus(properties.limit());
        List<Job> stalled = jobs.findStalled(
                FOOD_OBSERVATION,
                createdBefore,
                properties.batchSize()
        );

        // 2) 작업마다 행을 잠그고, 아직 끝나지 않았으면 실패로 바꾼다.
        List<Job> expired = stalled.stream()
                .map(job -> expireOne(job, now))
                .flatMap(Optional::stream)
                .toList();
        if (expired.isEmpty()) {
            return;
        }

        // 3) 실패로 바꾼 작업이 있을 때만 알린다. 전송 실패는 @Scheduled 기본 처리기가 로그로 남긴다.
        List<UUID> expiredIds = expired.stream()
                .map(Job::id)
                .toList();
        log.warn("Meal analysis jobs exceeded the processing limit: count={}, jobIds={}",
                expired.size(),
                expiredIds);
        alerts.publish(new MealAnalysisTimeoutAlert(
                expired,
                properties.limit(),
                now
        ));
    }

    /// 한 건이 실패해도 나머지는 계속 처리한다. 이미 커밋한 실패 처리가 알림에서 빠지지 않게 하기 위해서다.
    private Optional<Job> expireOne(Job job, Instant now) {
        try {
            return transaction.expire(job.id(), now);
        } catch (RuntimeException exception) {
            log.error("Meal analysis timeout expiry failed: jobId={}", job.id(), exception);
            return Optional.empty();
        }
    }

}
