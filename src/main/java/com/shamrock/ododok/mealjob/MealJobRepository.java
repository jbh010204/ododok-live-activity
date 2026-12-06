package com.shamrock.ododok.mealjob;

import com.shamrock.ododok.mealjob.MealJobs.Execution;
import com.shamrock.ododok.mealjob.MealJobs.Input;
import com.shamrock.ododok.mealjob.MealJobs.Job;
import com.shamrock.ododok.mealjob.MealJobs.Lease;
import com.shamrock.ododok.mealjob.MealJobs.Status;
import com.shamrock.ododok.mealjob.MealJobs.Type;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.shamrock.ododok.global.time.PersistedTime.floorToSecond;

/**
 * meal_jobs의 조회·행 잠금·조건부 상태 변경을 실행한다.
 * 작업 종류를 확인해 잘못 전달된 메시지가 다른 종류의 작업을 수정하지 못하게 한다.
 */
@Repository
@RequiredArgsConstructor
class MealJobRepository {

    private final NamedParameterJdbcTemplate jdbc;

    // 같은 업무 키로 다시 요청하면 기존 행을 유지한다. 새 행을 저장한 경우에만 outbox 이벤트를 만든다.
    private static final String INSERT_SQL = """
            insert into meal_jobs (
                id, meal_id, job_type, meal_photo_id, photo_generation, analysis_locale,
                user_id, baseline_revision, status, attempt_count, created_at, updated_at
            ) values (
                :id, :mealId, :type, :photoId, :generation, :locale,
                :userId, :revision, 'PENDING', 0, :now, :now
            ) on conflict do nothing
            """;

    boolean insert(Job job) {
        var parameters = identity(job)
                .addValue("mealId", job.mealId())
                .addValue("photoId", job.input().mealPhotoId())
                .addValue("generation", job.input().photoGeneration())
                .addValue("locale", job.input().analysisLocale())
                .addValue("userId", job.input().userId())
                .addValue("revision", job.input().baselineRevision())
                .addValue("now", timestamp(job.createdAt()));
        return jdbc.update(INSERT_SQL, parameters) == 1;
    }

    // 사진·칼로리는 식사당 한 행이다. 기준선은 버전마다 여러 행이 생기므로 findAll로 조회한다.
    private static final String FIND_SQL = """
            select id, meal_id, job_type, meal_photo_id, photo_generation, analysis_locale,
                   user_id, baseline_revision, status, attempt_count, processing_token, processing_until,
                   last_error_code, created_at, updated_at
            from meal_jobs
            where meal_id = :mealId and job_type = :type and baseline_revision is null
            """;

    Optional<Job> find(UUID mealId, Type type) {
        var parameters = new MapSqlParameterSource()
                .addValue("mealId", mealId)
                .addValue("type", type.name());
        return jdbc.query(
                FIND_SQL,
                parameters,
                MealJobRepository::toJob
        )
                .stream()
                .findFirst();
    }

    private static final String FIND_ALL_SQL = """
            select id, meal_id, job_type, meal_photo_id, photo_generation, analysis_locale,
                   user_id, baseline_revision, status, attempt_count, processing_token, processing_until,
                   last_error_code, created_at, updated_at
            from meal_jobs where meal_id in (:mealIds) and job_type = :type
            """;

    List<Job> findAll(Collection<UUID> mealIds, Type type) {
        var parameters = new MapSqlParameterSource()
                .addValue("mealIds", mealIds)
                .addValue("type", type.name());
        return jdbc.query(
                FIND_ALL_SQL,
                parameters,
                MealJobRepository::toJob
        );
    }

    // 처리 시간 제한 스케줄러의 후보 조회다. 잠그지 않으므로 실패 처리 전에 lock으로 다시 확인한다.
    private static final String FIND_STALLED_SQL = """
            select id, meal_id, job_type, meal_photo_id, photo_generation, analysis_locale,
                   user_id, baseline_revision, status, attempt_count, processing_token, processing_until,
                   last_error_code, created_at, updated_at
            from meal_jobs
            where job_type = :type
              -- MealJobs.Status.inProgress()와 같은 네 상태다.
              and status in ('PENDING', 'QUEUED', 'PROCESSING', 'RETRY_WAIT')
              and created_at <= :createdBefore
            order by created_at
            limit :limit
            """;

    List<Job> findStalled(Type type, Instant createdBefore, int limit) {
        var parameters = new MapSqlParameterSource()
                .addValue("type", type.name())
                .addValue("createdBefore", timestamp(createdBefore))
                .addValue("limit", limit);
        return jdbc.query(
                FIND_STALLED_SQL,
                parameters,
                MealJobRepository::toJob
        );
    }

    // 외부 AI 호출 전후의 짧은 트랜잭션에서만 잠근다. 구버전 호환 뷰도 같은 행을 잠근다.
    private static final String LOCK_SQL = """
            select id, meal_id, job_type, meal_photo_id, photo_generation, analysis_locale,
                   user_id, baseline_revision, status, attempt_count, processing_token, processing_until,
                   last_error_code, created_at, updated_at
            from meal_jobs where id = :id and job_type = :type for update
            """;

    Optional<Job> lock(UUID id, Type type) {
        var parameters = new MapSqlParameterSource()
                .addValue("id", id)
                .addValue("type", type.name());
        return jdbc.query(
                LOCK_SQL,
                parameters,
                MealJobRepository::toJob
        )
                .stream()
                .findFirst();
    }

    // 잠근 뒤 값이 바뀌지 않았는지 상태·시도 횟수·token을 조건으로 다시 확인한다.
    private static final String START_SQL = """
            update meal_jobs
            set status = 'PROCESSING', attempt_count = :attempts,
                processing_token = :token, processing_until = :until,
                last_error_code = null, updated_at = :now
            where id = :id and job_type = :type
              and status = :expectedStatus and attempt_count = :expectedAttempts
              and processing_token is not distinct from :expectedToken
            """;

    void start(Job previous, Job job) {
        var parameters = expected(previous)
                .addValue("attempts", job.execution().attemptCount())
                .addValue("token", job.execution().lease().token())
                .addValue("until", timestamp(job.execution().lease().until()))
                .addValue("now", timestamp(job.updatedAt()));
        requireOne(jdbc.update(START_SQL, parameters));
    }

    // 완료·실패·재시도 대기 모두 token과 만료 시각을 함께 비운다.
    private static final String FINISH_SQL = """
            update meal_jobs
            set status = :status, processing_token = null, processing_until = null,
                last_error_code = :error, baseline_unavailable = :unavailable, updated_at = :now
            where id = :id and job_type = :type
              and status = :expectedStatus and attempt_count = :expectedAttempts
              and processing_token is not distinct from :expectedToken
            """;

    boolean finish(
            Job job,
            Status status,
            String error,
            Instant now
    ) {
        return finish(
                job,
                status,
                error,
                false,
                now
        );
    }

    boolean finish(Job job, Status status, String error, boolean unavailable, Instant now) {
        var parameters = expected(job)
                .addValue("unavailable", unavailable)
                .addValue("status", status.name())
                .addValue("error", error)
                .addValue("now", timestamp(now));
        return jdbc.update(FINISH_SQL, parameters) == 1;
    }

    // 같은 칼로리 작업 ID를 재사용한다. 새 요청은 별도의 outbox 이벤트로 발행한다.
    private static final String RESTART_SQL = """
            update meal_jobs
            set status = 'PENDING', analysis_locale = :locale, attempt_count = 0,
                processing_token = null, processing_until = null,
                last_error_code = null, updated_at = :now
            where id = :id and job_type = 'CALORIE_ESTIMATION' and status in ('FAILED', 'REOPENABLE')
            """;

    void restartCalorie(UUID id, String locale, Instant now) {
        var parameters = new MapSqlParameterSource()
                .addValue("id", id)
                .addValue("locale", locale)
                .addValue("now", timestamp(now));
        requireOne(jdbc.update(RESTART_SQL, parameters));
    }

    // 음식 수정 트랜잭션이 식사 행을 먼저 잠갔다. 이 UPDATE는 그다음 작업 행을 잠근다.
    private static final String REOPEN_SQL = """
            update meal_jobs set status = 'REOPENABLE', updated_at = :now
            where meal_id = :mealId and job_type = 'CALORIE_ESTIMATION' and status = 'SUCCEEDED'
            """;

    void markCalorieReopenable(UUID mealId, Instant now) {
        var parameters = new MapSqlParameterSource()
                .addValue("mealId", mealId)
                .addValue("now", timestamp(now));
        jdbc.update(REOPEN_SQL, parameters);
    }

    // 메시지 발행 기록이 늦어도 실행 중이거나 끝난 작업을 QUEUED로 되돌리지 않는다.
    private static final String MARK_QUEUED_SQL = """
            update meal_jobs set status = 'QUEUED', updated_at = :now
            where id = :id and job_type = :type and status = 'PENDING'
            """;

    void markQueued(UUID id, Type type, Instant now) {
        var parameters = new MapSqlParameterSource()
                .addValue("id", id)
                .addValue("type", type.name())
                .addValue("now", timestamp(now));
        jdbc.update(MARK_QUEUED_SQL, parameters);
    }

    // 현재 token의 응답만 저장한다. 만료 시각은 MealJobs가 행을 잠근 뒤 확인한다.
    private static final String STORE_RESULT_SQL = """
            update meal_jobs set result_json = :result
            where id = :id and job_type = 'BASELINE_REANALYSIS'
              and status = 'PROCESSING' and processing_token = :token
            """;

    boolean storeResult(Job job, String result) {
        var parameters = identity(job)
                .addValue("token", job.execution().lease().token())
                .addValue("result", result);
        return jdbc.update(STORE_RESULT_SQL, parameters) == 1;
    }

    private static MapSqlParameterSource identity(Job job) {
        return new MapSqlParameterSource()
                .addValue("id", job.id())
                .addValue("type", job.type().name());
    }

    private static MapSqlParameterSource expected(Job job) {
        return identity(job)
                .addValue("expectedStatus", job.execution().status().name())
                .addValue("expectedAttempts", job.execution().attemptCount())
                .addValue("expectedToken", job.execution().lease().token());
    }

    private static Timestamp timestamp(Instant instant) {
        return instant == null ? null : Timestamp.from(floorToSecond(instant));
    }

    private static void requireOne(int changed) {
        if (changed != 1) {
            throw new IllegalStateException("Locked meal job disappeared");
        }
    }

    private static Job toJob(ResultSet row, int rowNumber) throws SQLException {
        var input = new Input(
                row.getObject("meal_photo_id", UUID.class),
                row.getObject("photo_generation", Integer.class),
                row.getString("analysis_locale"),
                row.getObject("user_id", UUID.class),
                row.getObject("baseline_revision", Long.class)
        );
        Timestamp until = row.getTimestamp("processing_until");
        UUID token = row.getObject("processing_token", UUID.class);
        Instant expiresAt = until == null ? null : until.toInstant();
        var lease = token == null && expiresAt == null
                ? Lease.none()
                : new Lease(token, expiresAt);
        var execution = new Execution(
                Status.valueOf(row.getString("status")),
                row.getInt("attempt_count"),
                lease,
                row.getString("last_error_code")
        );
        return new Job(
                row.getObject("id", UUID.class),
                Type.valueOf(row.getString("job_type")),
                row.getObject("meal_id", UUID.class),
                input,
                execution,
                row.getTimestamp("created_at").toInstant(),
                row.getTimestamp("updated_at").toInstant()
        );
    }
}
