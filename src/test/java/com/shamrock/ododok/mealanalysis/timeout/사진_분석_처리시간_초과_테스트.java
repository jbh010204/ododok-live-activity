package com.shamrock.ododok.mealanalysis.timeout;

import com.shamrock.ododok.LocalProfileIntegrationTest;
import com.shamrock.ododok.mealanalysis.job.MealAnalysisJobExecutionTransaction;
import com.shamrock.ododok.mealjob.MealJobs;
import com.shamrock.ododok.mealjob.MealJobs.Claim;
import com.shamrock.ododok.mealjob.MealJobs.Job;
import com.shamrock.ododok.mealjob.MealJobs.Status;
import com.shamrock.ododok.mealjob.MealJobs.Type;
import com.shamrock.ododok.support.MealRows;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** 접수 후 3분이 지난 사진 분석을 API 서버가 실패로 끝내고, 바꾼 작업이 있을 때만 알리는지 검증한다. */
@SpringBootTest
@Transactional
class 사진_분석_처리시간_초과_테스트 extends LocalProfileIntegrationTest {

    private static final Instant 접수 = Instant.parse("2026-12-06T03:00:00Z");
    private static final Duration 제한 = Duration.ofMinutes(3);
    private static final Duration LEASE = Duration.ofMinutes(2);
    private static final int MAX_ATTEMPTS = 3;

    @Autowired private MealJobs jobs;
    @Autowired private MealAnalysisJobExecutionTransaction transaction;
    @Autowired private JdbcTemplate jdbc;

    private final List<MealAnalysisTimeoutAlert> 보낸_알림 = new ArrayList<>();
    private UUID user;

    @BeforeEach
    void 사용자를_준비한다() {
        user = UUID.randomUUID();
        jdbc.update("insert into users (id) values (?)", user);
    }

    @Nested
    class 실패_처리_대상 {

        @Test
        void 접수_후_3분이_지난_미완료_작업을_PROCESSING_TIMEOUT으로_실패_처리한다() {
            Job job = 접수된_작업();
            jobs.markQueued(job.id(), Type.FOOD_OBSERVATION, 접수);

            확인한다(접수.plus(제한));

            Job current = 현재(job);
            assertThat(current.execution().status()).isEqualTo(Status.FAILED);
            assertThat(current.execution().lastErrorCode()).isEqualTo("PROCESSING_TIMEOUT");
            assertThat(current.execution().lease()).isEqualTo(MealJobs.Lease.none());
            assertThat(알린_작업()).contains(job.id());
        }

        @Test
        void 접수_후_3분이_안_된_작업은_그대로_둔다() {
            Job job = 접수된_작업();

            확인한다(접수.plus(제한).minusSeconds(1));

            assertThat(현재(job).execution().status()).isEqualTo(Status.PENDING);
            assertThat(알린_작업()).doesNotContain(job.id());
        }

        @Test
        void 이미_끝난_작업은_3분이_지나도_바꾸지_않는다() {
            Job job = 접수된_작업();
            Claim.Claimed claimed = 선점(job, 접수);
            jobs.complete(
                    현재(job),
                    claimed.job().execution().lease().token(),
                    Status.SUCCEEDED,
                    null,
                    접수.plusSeconds(10)
            );

            확인한다(접수.plus(제한));

            assertThat(현재(job).execution().status()).isEqualTo(Status.SUCCEEDED);
            assertThat(알린_작업()).doesNotContain(job.id());
        }

        @Test
        void 실패_처리_뒤_도착한_worker_결과는_저장하지_않는다() {
            Job job = 접수된_작업();
            Claim.Claimed claimed = 선점(job, 접수.plusSeconds(150));

            확인한다(접수.plus(제한));
            boolean saved = jobs.complete(
                    현재(job),
                    claimed.job().execution().lease().token(),
                    Status.SUCCEEDED,
                    null,
                    접수.plus(제한).plusSeconds(5)
            );

            assertThat(saved).isFalse();
            assertThat(현재(job).execution().status()).isEqualTo(Status.FAILED);
        }
    }

    @Nested
    class 알림 {

        @Test
        void 멈춘_단계와_마지막_오류_코드와_먼저_확인할_곳을_담는다() {
            Job job = 접수된_작업();
            Claim.Claimed claimed = 선점(job, 접수);
            jobs.failure(
                    현재(job),
                    claimed.job().execution().lease().token(),
                    "PROVIDER_TIMEOUT",
                    true,
                    MAX_ATTEMPTS,
                    접수.plusSeconds(30)
            );

            확인한다(접수.plus(제한));

            assertThat(보낸_알림).hasSize(1);
            assertThat(알린_작업()).contains(job.id());
            String json = 보낸_알림.getFirst().toJson();
            assertThat(json)
                    .contains("재시도 대기")
                    .contains("RETRY_WAIT")
                    .contains("PROVIDER_TIMEOUT")
                    .contains("마지막 오류 코드 확인")
                    .contains(job.id().toString());
        }

        @Test
        void 알림_전송이_실패해도_작업은_실패로_남는다() {
            Job job = 접수된_작업();
            MealAnalysisTimeoutAlerts 실패하는_알림 = alert -> {
                throw new IllegalStateException("SNS unavailable");
            };

            assertThatThrownBy(() -> 스케줄러(접수.plus(제한), 실패하는_알림).expireStalledJobs())
                    .isInstanceOf(IllegalStateException.class);

            assertThat(현재(job).execution().status()).isEqualTo(Status.FAILED);
        }
    }

    /// H2 DB는 테스트 클래스끼리 공유한다. 다른 클래스가 커밋한 작업도 함께 실패 처리될 수 있어 이 테스트의 작업만 본다.
    private List<UUID> 알린_작업() {
        return 보낸_알림.stream()
                .flatMap(alert -> alert.expired().stream())
                .map(Job::id)
                .toList();
    }

    private void 확인한다(Instant now) {
        스케줄러(now, 보낸_알림::add).expireStalledJobs();
    }

    private MealAnalysisTimeoutScheduler 스케줄러(Instant now, MealAnalysisTimeoutAlerts alerts) {
        var properties = new MealAnalysisTimeoutProperties(
                제한,
                100,
                new MealAnalysisTimeoutProperties.Alert(false, null, null)
        );
        return new MealAnalysisTimeoutScheduler(
                jobs,
                transaction,
                properties,
                alerts,
                Clock.fixed(now, ZoneOffset.UTC)
        );
    }

    private Job 접수된_작업() {
        UUID meal = MealRows.inProgressMeal(
                jdbc,
                user,
                접수
        );
        UUID photo = UUID.randomUUID();
        jdbc.update("""
                insert into meal_photos (
                    id, meal_record_id, generation, status, storage_key, content_type,
                    byte_size, checksum_sha256, asset_version, focal_point_x, focal_point_y,
                    zoom_scale, created_at, expires_at, available_at
                ) values (?, ?, 1, 'AVAILABLE', ?, 'image/jpeg', 1234, ?, 'v1', 0.5, 0.5, 1.0, ?, ?, ?)
                """,
                photo,
                meal,
                "test/" + photo,
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                접수,
                접수.plus(Duration.ofDays(1)),
                접수);
        Job job = Job.food(
                UUID.randomUUID(),
                meal,
                photo,
                1,
                "ko",
                접수
        );
        jobs.enqueue(job);
        return job;
    }

    private Claim.Claimed 선점(Job job, Instant now) {
        return (Claim.Claimed) jobs.claim(
                job.id(),
                Type.FOOD_OBSERVATION,
                now,
                LEASE,
                MAX_ATTEMPTS
        );
    }

    private Job 현재(Job job) {
        return jobs.lock(job.id(), Type.FOOD_OBSERVATION).orElseThrow();
    }
}
