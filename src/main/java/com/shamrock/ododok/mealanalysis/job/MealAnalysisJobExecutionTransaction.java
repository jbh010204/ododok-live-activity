package com.shamrock.ododok.mealanalysis.job;

import com.shamrock.ododok.mealanalysis.food.DetectedMealFoodAppender;
import com.shamrock.ododok.mealanalysis.observation.AnalysisLocale;
import com.shamrock.ododok.mealanalysis.observation.FoodObservationResult;
import com.shamrock.ododok.mealjob.MealJobs;
import com.shamrock.ododok.mealjob.MealJobs.Job;
import com.shamrock.ododok.mealjob.MealJobs.Status;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static com.shamrock.ododok.mealanalysis.job.MealAnalysisClaim.ClaimedJob;
import static com.shamrock.ododok.mealjob.MealJobs.Type.FOOD_OBSERVATION;

/**
 * MealAnalysisJobProcessor가 사진 분석 작업의 선점과 결과 저장을 요청하는 진입점이다.
 * 처리권은 MealJobs가 관리하고, 이 클래스는 분석 시도 이력·원본 결과·현재 음식을 같은 트랜잭션에 저장한다.
 */
@Service
@RequiredArgsConstructor
public class MealAnalysisJobExecutionTransaction {

    // 처리 시간 제한을 넘겨 API 서버가 실패 처리한 작업의 last_error_code다. iOS 응답에는 나가지 않는다.
    private static final String PROCESSING_TIMEOUT = "PROCESSING_TIMEOUT";

    private final MealJobs jobs;
    private final MealAnalysisRunRepository runRepository;
    private final MealAnalysisResultRepository resultRepository;
    private final DetectedMealFoodAppender detectedFoodAppender;

    /** 중복 전달은 공통 행 잠금으로 직렬화한다. token이 바뀌기 전까지 사진 분석의 늦은 완료를 허용한다. */
    @Transactional
    public MealAnalysisClaim claim(UUID jobId, Instant now, Duration lease, int maxAttempts) {
        return switch (jobs.claim(
                jobId,
                FOOD_OBSERVATION,
                now,
                lease,
                maxAttempts
        )) {
            case MealJobs.Claim.Claimed claim -> new MealAnalysisClaim.Claimed(toClaimed(claim));
            case MealJobs.Claim.Busy busy -> new MealAnalysisClaim.Busy(busy.retryAfter());
            case MealJobs.Claim.Finished ignored -> new MealAnalysisClaim.Finished();
            case MealJobs.Claim.Missing ignored -> new MealAnalysisClaim.Missing();
            case MealJobs.Claim.Exhausted ignored -> new MealAnalysisClaim.Exhausted();
            case MealJobs.Claim.Ready ignored -> throw new IllegalStateException("Expected a started job");
        };
    }

    /**
     * 현재 token의 응답만 저장한다. 재전달되거나 이전 worker가 늦게 응답해도 결과를 중복 생성하지 않는다.
     * 음식 없음도 작업은 SUCCEEDED이며, EMPTY 여부는 불변 분석 결과가 보존한다.
     */
    @Transactional
    public Completion complete(ClaimedJob claimed, FoodObservationResult result, Instant now) {
        // 1) 이미 저장한 결과가 있거나 작업이 삭제됐으면 이번 응답을 버린다.
        Job job = jobs.lock(claimed.jobId(), FOOD_OBSERVATION).orElse(null);
        if (job == null || resultRepository.existsByJobId(claimed.jobId())) {
            return Completion.LOST_LEASE;
        }
        // 2) 음식 쓰기 전에 처리권을 확인한다. 완료 표시도 아래 결과 저장과 함께 롤백된다.
        if (!jobs.complete(
                job,
                claimed.processingToken(),
                Status.SUCCEEDED,
                null,
                now
        )) {
            return Completion.LOST_LEASE;
        }

        // 3) run은 AI 호출 이력, result는 수정하지 않는 분석 원본, appender는 사용자가 편집할 현재 음식을 저장한다.
        MealAnalysisRun run = runRepository.save(MealAnalysisRun.from(
                UUID.randomUUID(),
                claimed.jobId(),
                claimed.attemptNumber(),
                result,
                now
        ));
        MealAnalysisResultEntity savedResult = resultRepository.save(MealAnalysisResultEntity.create(
                UUID.randomUUID(),
                claimed.jobId(),
                run.getId(),
                result,
                now
        ));
        detectedFoodAppender.append(
                claimed.mealRecordId(),
                savedResult.getId(),
                result.foods(),
                now,
                result.run(),
                job.input().photoGeneration(),
                result.mealTarget()
        );
        return result.status() == FoodObservationResult.Status.EMPTY ? Completion.EMPTY : Completion.SUCCEEDED;
    }

    /** worker가 사진 교체·삭제를 확인한 경우, 이 응답을 적용하지 않는 상태로 끝낸다. */
    @Transactional
    public Completion obsolete(ClaimedJob claimed, Instant now) {
        Job job = jobs.lock(claimed.jobId(), FOOD_OBSERVATION).orElse(null);
        if (job == null) {
            return Completion.LOST_LEASE;
        }
        return jobs.complete(
                job,
                claimed.processingToken(),
                Status.OBSOLETE,
                "PHOTO_OBSOLETE",
                now
        )
                ? Completion.OBSOLETE : Completion.LOST_LEASE;
    }

    /** AI 호출 실패를 현재 처리권에만 반영한다. 재시도 가능 여부와 횟수에 따라 다시 대기하거나 종료한다. */
    @Transactional
    public Failure failure(ClaimedJob claimed, String errorCode, boolean retryable, int maxAttempts, Instant now) {
        Job job = jobs.lock(claimed.jobId(), FOOD_OBSERVATION).orElse(null);
        if (job == null) {
            return Failure.LOST_LEASE;
        }
        return switch (jobs.failure(
                job,
                claimed.processingToken(),
                errorCode,
                retryable,
                maxAttempts,
                now
        )) {
            case RETRY -> Failure.RETRY;
            case FAILED -> Failure.FAILED;
            case LOST_LEASE -> Failure.LOST_LEASE;
        };
    }

    /**
     * 접수 후 처리 시간 제한을 넘긴 작업을 PROCESSING_TIMEOUT으로 실패 처리한다.
     * 실패로 바꾼 경우에만 바꾸기 직전 작업을 반환해, 알림이 멈춘 단계와 마지막 오류 코드를 보여 줄 수 있게 한다.
     */
    @Transactional
    public Optional<Job> expire(UUID jobId, Instant now) {
        return jobs.expire(
                jobId,
                FOOD_OBSERVATION,
                PROCESSING_TIMEOUT,
                now
        );
    }

    private static ClaimedJob toClaimed(MealJobs.Claim.Claimed claim) {
        Job job = claim.job();
        return new ClaimedJob(
                job.id(),
                job.mealId(),
                job.input().mealPhotoId(),
                job.input().photoGeneration(),
                AnalysisLocale.fromCode(job.input().analysisLocale()),
                job.execution().attemptCount(),
                job.createdAt(),
                job.execution().lease().token(),
                claim.reclaimed()
        );
    }

    /** 사진 worker가 SQS 응답 처리와 지표 기록에 사용하는 결과다. DB 상태 enum과는 별개다. */
    public enum Completion { SUCCEEDED, EMPTY, OBSOLETE, LOST_LEASE }
    public enum Failure { RETRY, FAILED, LOST_LEASE }
}
