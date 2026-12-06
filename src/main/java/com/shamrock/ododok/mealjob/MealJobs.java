package com.shamrock.ododok.mealjob;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * 사진 분석·칼로리 추정·기준선 재분석의 작업 생성과 실행 상태를 관리한다.
 * AI 입력 검증과 결과 저장은 각 도메인 서비스가 담당하며, DB 변경은 호출한 서비스의 트랜잭션에 묶는다.
 */
@Service
@RequiredArgsConstructor
public class MealJobs {

    private final MealJobRepository repository;

    public enum Type { FOOD_OBSERVATION, CALORIE_ESTIMATION, BASELINE_REANALYSIS }

    /**
     * 세 작업의 접수·발행·실행과 종료를 같은 상태로 나타낸다.
     * 음식 없음과 기준선 생성 불가 같은 세부 결과는 분석 결과·사유 코드가 소유한다.
     */
    public enum Status {
        // ── 세 작업의 공통 진행 단계 ──
        /** 작업과 outbox 이벤트를 저장했지만 SQS 발행 성공은 아직 기록하지 않았다. */
        PENDING,
        /** SQS 발행 성공을 기록했고, worker가 아직 작업을 선점하지 않았다. */
        QUEUED,
        /** worker에 처리권을 발급했다. 만료되면 다른 worker가 재선점할 수 있다. */
        PROCESSING,
        /** 재시도 가능한 실패 뒤 처리권을 반납하고 다음 SQS 전달을 기다린다. */
        RETRY_WAIT,

        // ── 이번 실행의 종료 결과: 적용되는 작업 종류가 다르다 ──
        /** [공통] 분석·칼로리 계산·기준선 반영을 완료했다. 음식 없는 정상 분석도 포함한다. */
        SUCCEEDED,
        /** [공통] 입력·결과 검증 실패나 오류로 종료했다. 사유 코드로 원인을 구분한다. */
        FAILED,
        /** [사진·기준선] 현재 입력과 맞지 않거나 기준선이 낡았거나 식사가 삭제돼 결과를 적용하지 않는다. */
        OBSOLETE,
        /**
         * [칼로리] 실행은 끝났지만 음식 수정으로 새 계산 대상이 생겼다.
         * 대상이 남아 있으면 다음 칼로리 계산 요청을 받는다. 자동 실행을 뜻하지 않는다.
         */
        REOPENABLE;

        /** 이번 실행의 종료 여부다. REOPENABLE도 종료됐으며 별도 요청을 받아야 다시 실행한다. */
        public boolean finished() {
            return switch (this) {
                case PENDING, QUEUED, PROCESSING, RETRY_WAIT -> false;
                default -> true;
            };
        }

        public boolean inProgress() {
            return !finished();
        }
    }

    /**
     * 사진·칼로리·기준선 재분석에 필요한 입력값이다.
     * 해당 작업에서 쓰지 않는 필드는 null이며, 허용되는 필드 조합은 DB CHECK로 검증한다.
     */
    public record Input(
            UUID mealPhotoId,                // 분석할 사진 ID (사진 분석만 사용)
            Integer photoGeneration,         // 사진 교체 번호 (사진 분석만 사용)
            String analysisLocale,           // 분석 결과 언어 (사진·칼로리 작업)
            UUID userId,                     // 재분석할 식사의 소유자
            Long baselineRevision            // 재분석을 요청한 기준선 버전
    ) { }

    /**
     * worker가 이번 실행의 처리권을 확인할 때 쓰는 token과 만료 시각이다.
     * 선점할 때 함께 발급하고 종료할 때 함께 비운다. 처리권이 없는 상태는 none()으로 표현한다.
     */
    public record Lease(UUID token, Instant until) {
        public Lease {
            if ((token == null) != (until == null)) {
                throw new IllegalArgumentException("Lease token and expiry must both be present or absent");
            }
        }

        public static Lease none() {
            return new Lease(null, null);
        }

        private boolean activeAt(Instant now) {
            return until != null && until.isAfter(now);
        }
    }

    /**
     * worker가 실제 실행을 시작한 횟수와 현재 처리권을 함께 관리한다.
     * 중복 메시지만 받은 경우에는 시도 횟수를 늘리지 않는다.
     */
    public record Execution(
            Status status,                   // 세 작업의 공통 실행 상태
            int attemptCount,                // 실제 처리권을 발급한 횟수
            Lease lease,
            String lastErrorCode
    ) {
        private static Execution pending() {
            return new Execution(
                    Status.PENDING,
                    0,
                    Lease.none(),
                    null
            );
        }

        private Execution started(UUID token, Instant until) {
            return new Execution(
                    Status.PROCESSING,
                    attemptCount + 1,
                    new Lease(token, until),
                    null
            );
        }
    }

    /**
     * 식사 작업 하나의 식별자·입력·실행 상태를 담는다.
     * 선점·재시작 시 DB의 현재값과 비교할 수 있도록 조회 당시의 값을 보존한다.
     */
    public record Job(
            UUID id,                         // SQS 메시지와 분석 이력이 참조하는 작업 ID
            Type type,                       // 사진 분석·칼로리 추정·기준선 재분석 구분
            UUID mealId,                     // 이 작업이 속한 식사
            Input input,
            Execution execution,
            Instant createdAt,
            Instant updatedAt
    ) {
        public static Job food(UUID id, UUID mealId, UUID photoId, int generation, String locale, Instant now) {
            var input = new Input(
                    photoId,
                    generation,
                    locale,
                    null,
                    null
            );
            return pending(
                    id,
                    Type.FOOD_OBSERVATION,
                    mealId,
                    input,
                    now
            );
        }

        public static Job calorie(UUID id, UUID mealId, String locale, Instant now) {
            var input = new Input(
                    null,
                    null,
                    locale,
                    null,
                    null
            );
            return pending(
                    id,
                    Type.CALORIE_ESTIMATION,
                    mealId,
                    input,
                    now
            );
        }

        public static Job reanalysis(UUID id, UUID mealId, UUID userId, long revision, Instant now) {
            var input = new Input(
                    null,
                    null,
                    null,
                    userId,
                    revision
            );
            return pending(
                    id,
                    Type.BASELINE_REANALYSIS,
                    mealId,
                    input,
                    now
            );
        }

        private static Job pending(UUID id, Type type, UUID mealId, Input input, Instant now) {
            return new Job(
                    id,
                    type,
                    mealId,
                    input,
                    Execution.pending(),
                    now,
                    now
            );
        }

        /**
         * 사진 분석은 token이 같으면 기한이 지난 뒤에도 결과 저장을 허용한다.
         * 칼로리·기준선 재분석은 token 일치와 유효 기한을 모두 확인한다.
         */
        public boolean owns(UUID token, Instant now) {
            Lease lease = execution.lease();
            if (execution.status() != Status.PROCESSING || token == null || !token.equals(lease.token())) {
                return false;
            }
            return type == Type.FOOD_OBSERVATION || lease.activeAt(now);
        }

        private Job started(UUID token, Instant until, Instant now) {
            Execution started = execution.started(token, until);
            return new Job(
                    id,
                    type,
                    mealId,
                    input,
                    started,
                    createdAt,
                    now
            );
        }
    }

    /**
     * 작업을 시작할 수 있는지 확인한 결과다.
     * Ready는 DB 행만 잠근 상태이고, Claimed는 worker에 처리권까지 발급한 상태다.
     */
    public sealed interface Claim {
        record Ready(Job job) implements Claim { }
        record Claimed(Job job, boolean reclaimed) implements Claim { }
        record Busy(Duration retryAfter) implements Claim { }
        record Finished() implements Claim { }
        record Missing() implements Claim { }
        record Exhausted() implements Claim { }
    }

    public enum Failure { RETRY, FAILED, LOST_LEASE }

    /**
     * 새 작업을 저장한 경우에만 true를 반환한다.
     * 호출한 서비스는 true일 때 같은 트랜잭션에서 outbox 이벤트도 저장한다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean enqueue(Job job) {
        if (job.execution().status() != Status.PENDING || job.execution().attemptCount() != 0) {
            throw new IllegalArgumentException("Only a new pending job can be enqueued");
        }
        return repository.insert(job);
    }

    /**
     * 사진·칼로리 작업은 식사당 하나이므로 단건으로 조회한다.
     * 기준선 재분석은 버전마다 작업이 생기므로 findAll로 조회한다.
     */
    @Transactional(readOnly = true)
    public Optional<Job> find(UUID mealId, Type type) {
        if (type == Type.BASELINE_REANALYSIS) {
            throw new IllegalArgumentException("Use findAll for revisioned baseline jobs");
        }
        return repository.find(mealId, type);
    }

    @Transactional(readOnly = true)
    public List<Job> findAll(Collection<UUID> mealIds, Type type) {
        return mealIds.isEmpty() ? List.of() : repository.findAll(mealIds, type);
    }

    /**
     * ID와 작업 종류가 모두 일치하는 행을 잠근다.
     * 잠금은 이 메서드를 호출한 트랜잭션이 끝날 때 풀린다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<Job> lock(UUID id, Type type) {
        return repository.lock(id, type);
    }

    /**
     * 이미 끝난 작업 → 다른 worker가 실행 중인 작업 → 최대 시도 횟수 도달 순서로 확인한다.
     * 마지막 시도를 실행 중인 작업이 중복 메시지 때문에 실패로 끝나지 않도록 한다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Claim prepare(UUID id, Type type, Instant now, int maxAttempts) {
        Job job = repository.lock(id, type).orElse(null);
        if (job == null) {
            return new Claim.Missing();
        }
        if (job.execution().status().finished()) {
            return new Claim.Finished();
        }
        if (job.execution().status() == Status.PROCESSING && job.execution().lease().activeAt(now)) {
            return new Claim.Busy(Duration.between(now, job.execution().lease().until()));
        }
        if (job.execution().attemptCount() >= maxAttempts) {
            repository.finish(
                    job,
                    Status.FAILED,
                    "RETRY_EXHAUSTED",
                    now
            );
            return new Claim.Exhausted();
        }
        return new Claim.Ready(job);
    }

    /**
     * 입력 검사를 마친 작업에 처리권을 발급한다. prepare와 같은 트랜잭션에서 호출해야 한다.
     * 입력 검사에서 종료한 재분석 작업은 이 메서드를 호출하지 않아 시도 횟수를 소모하지 않는다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Claim.Claimed startPrepared(Claim.Ready ready, Instant now, Duration lease) {
        Job previous = ready.job();
        requireCurrent(previous);
        if (previous.execution().status().finished()
                || previous.execution().lease().activeAt(now)) {
            throw new IllegalStateException("Job is not ready to start");
        }
        Job started = previous.started(
                UUID.randomUUID(),
                now.plus(lease),
                now
        );
        repository.start(previous, started);
        return new Claim.Claimed(started, previous.execution().status() == Status.PROCESSING);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public Claim claim(UUID id, Type type, Instant now, Duration lease, int maxAttempts) {
        Claim prepared = prepare(
                id,
                type,
                now,
                maxAttempts
        );
        return prepared instanceof Claim.Ready ready ? startPrepared(
                ready,
                now,
                lease
        ) : prepared;
    }

    /**
     * 현재 처리권이 일치할 때만 작업을 끝낸다.
     * 호출한 서비스는 AI 결과 저장도 같은 트랜잭션에서 실행해 상태만 완료로 남지 않게 해야 한다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean complete(Job job, UUID token, Status status, String errorCode, Instant now) {
        Job current = repository.lock(job.id(), job.type()).orElse(null);
        if (current == null || !current.owns(token, now)) {
            return false;
        }
        if (!status.finished()) {
            throw new IllegalArgumentException("Expected a terminal job status");
        }
        return repository.finish(
                current,
                status,
                errorCode,
                now
        );
    }

    /**
     * 조회한 작업이 DB의 현재값과 같을 때 종료 상태로 바꾼다.
     * 기준선의 입력 검사와 AI 결과 확정에 사용하며 시도 횟수는 유지한다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void finishPrepared(Job job, Status status, String errorCode, Instant now) {
        if (!status.finished()) {
            throw new IllegalArgumentException("Expected a terminal job status");
        }
        finishPrepared(
                job,
                status,
                errorCode,
                false,
                now
        );
    }

    /** 기준선 입력·결과가 부적합하면 FAILED로 끝내고 구버전의 UNAVAILABLE 읽기를 보존한다. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void finishUnavailablePrepared(Job job, String errorCode, Instant now) {
        if (job.type() != Type.BASELINE_REANALYSIS) {
            throw new IllegalArgumentException("Only baseline jobs have an unavailable result");
        }
        finishPrepared(
                job,
                Status.FAILED,
                errorCode,
                true,
                now
        );
    }

    private void finishPrepared(Job job, Status status, String errorCode, boolean unavailable, Instant now) {
        requireCurrent(job);
        boolean finished = repository.finish(
                job,
                status,
                errorCode,
                unavailable,
                now
        );
        if (!finished) {
            throw new IllegalStateException("Meal job changed before finishing");
        }
    }

    /**
     * 접수 시각이 기준 이전인데 아직 끝나지 않은 작업을 오래된 순서로 최대 limit건 조회한다.
     * 잠그지 않은 후보이므로 실패 처리는 expire가 행을 잠근 뒤 다시 판단한다.
     */
    @Transactional(readOnly = true)
    public List<Job> findStalled(Type type, Instant createdBefore, int limit) {
        return repository.findStalled(
                type,
                createdBefore,
                limit
        );
    }

    /**
     * 끝나지 않은 작업을 처리 시간 초과로 FAILED 처리하고, 바꾸기 직전의 작업을 반환한다.
     * 이미 끝난 작업이면 비어 있다. 처리권도 비우므로 늦게 도착한 worker 결과는 owns에서 거절된다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<Job> expire(UUID id, Type type, String errorCode, Instant now) {
        Job current = repository.lock(id, type).orElse(null);
        if (current == null || current.execution().status().finished()) {
            return Optional.empty();
        }
        boolean expired = repository.finish(
                current,
                Status.FAILED,
                errorCode,
                now
        );
        return expired ? Optional.of(current) : Optional.empty();
    }

    /**
     * 재시도 가능한 오류이고 최대 시도 횟수에 도달하지 않았으면 RETRY_WAIT로 바꾼다.
     * 다른 worker로 token이 바뀐 작업은 수정하지 않는다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Failure failure(Job job, UUID token, String code, boolean retryable, int maxAttempts, Instant now) {
        Job current = repository.lock(job.id(), job.type()).orElse(null);
        if (current == null || !current.owns(token, now)) {
            return Failure.LOST_LEASE;
        }
        boolean retry = retryable && current.execution().attemptCount() < maxAttempts;
        Status status = retry ? Status.RETRY_WAIT : Status.FAILED;
        if (!repository.finish(current, status, code, now)) {
            return Failure.LOST_LEASE;
        }
        return retry ? Failure.RETRY : Failure.FAILED;
    }

    /**
     * 칼로리 계산이 실패했거나 음식이 바뀌어 다시 계산해야 할 때 같은 작업 ID를 재사용한다.
     * 음식에 저장한 칼로리는 유지하고 시도 횟수를 0으로 돌려 새 요청을 시작한다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Job restartCalorie(Job job, String locale, Instant now) {
        requireCurrent(job);
        if (job.type() != Type.CALORIE_ESTIMATION
                || (job.execution().status() != Status.FAILED && job.execution().status() != Status.REOPENABLE)) {
            throw new IllegalStateException("Only failed or reopenable calorie jobs can restart");
        }
        repository.restartCalorie(
                job.id(),
                locale,
                now
        );
        return repository.lock(job.id(), Type.CALORIE_ESTIMATION).orElseThrow();
    }

    /**
     * 음식이 변경된 식사의 SUCCEEDED 작업을 REOPENABLE로 바꾼다.
     * 다음 요청에서 이미 저장한 칼로리를 유지하고 남은 대상만 다시 계산할 수 있게 한다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void markCalorieReopenable(UUID mealId, Instant now) {
        repository.markCalorieReopenable(mealId, now);
    }

    /**
     * 메시지 발행을 기록할 때 PENDING 작업만 QUEUED로 바꾼다.
     * 발행 기록보다 worker가 먼저 실행한 경우 그 진행 상태를 되돌리지 않는다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void markQueued(UUID id, Type type, Instant now) {
        repository.markQueued(
                id,
                type,
                now
        );
    }

    /**
     * 현재 실행의 재분석 결과를 JSON으로 저장한다. 기준선에 채택하지 않는 결과도 남길 수 있다.
     * token과 유효 기한이 맞지 않으면 거절해 이전 worker가 새 실행의 결과를 덮지 못하게 한다.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void storeReanalysisResult(Job job, String result, Instant now) {
        Job current = repository.lock(job.id(), job.type()).orElseThrow();
        if (job.type() != Type.BASELINE_REANALYSIS
                || !current.owns(job.execution().lease().token(), now)
                || !repository.storeResult(current, result)) {
            throw new IllegalStateException("Reanalysis result lost its processing lease");
        }
    }

    private void requireCurrent(Job expected) {
        Job current = repository.lock(expected.id(), expected.type()).orElseThrow();
        if (!current.equals(expected)) {
            throw new IllegalStateException("Meal job snapshot is stale");
        }
    }
}
