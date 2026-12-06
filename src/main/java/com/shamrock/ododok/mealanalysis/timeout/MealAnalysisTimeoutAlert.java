package com.shamrock.ododok.mealanalysis.timeout;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.shamrock.ododok.mealjob.MealJobs.Job;
import com.shamrock.ododok.mealjob.MealJobs.Status;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.EnumMap;
import java.util.Map;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * 한 번의 확인에서 실패로 바꾼 사진 분석 작업을 Slack(Amazon Q 사용자 정의 알림) 메시지로 만든다.
 * 멈춘 단계마다 먼저 확인할 곳을 붙여, 알림만 보고 어느 구간이 막혔는지 알 수 있게 한다.
 */
record MealAnalysisTimeoutAlert(
        List<Job> expired,               // 실패로 바꾸기 직전 작업. 상태·시도 횟수·마지막 오류 코드가 멈춘 지점이다
        Duration limit,                  // 접수 후 처리 시간 제한
        Instant checkedAt                // 스케줄러가 확인한 시각
) {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    // 한 번에 최대 batch-size(100)건이 실패할 수 있다. Slack 메시지가 길어지지 않게 10건만 나열한다.
    private static final int LISTED_JOBS = 10;
    private static final DateTimeFormatter KST_FORMATTER = DateTimeFormatter
            .ofPattern("yyyy-MM-dd HH:mm:ss 'KST'")
            .withZone(ZoneId.of("Asia/Seoul"));

    String toJson() {
        String description = String.join(
                "\n",
                "접수 후 " + limit.toMinutes() + "분이 지나 *" + expired.size() + "건*을 실패 처리했습니다.",
                "",
                "🧭 *멈춘 단계*",
                stageLines(),
                "",
                "📋 *작업*",
                jobLines(),
                "",
                "🔎 확인 시각 `" + KST_FORMATTER.format(checkedAt) + "`");
        try {
            return OBJECT_MAPPER.writeValueAsString(Map.of(
                    "version", "1.0",
                    "source", "custom",
                    // 여러 API 인스턴스가 같은 시각에 보내도 겹치지 않게 매번 새 값을 쓴다.
                    "id", UUID.randomUUID().toString(),
                    "content", Map.of(
                            "textType", "client-markdown",
                            "title", "⏱️ 사진 분석 처리 시간 초과",
                            "description", description
                    )
            ));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Failed to serialize meal analysis timeout alert", exception);
        }
    }

    // ── 멈춘 단계별 개수: 진행 순서(전송 전 → 큐 대기 → AI 처리 중 → 재시도 대기)로 적는다 ──

    private String stageLines() {
        Map<Status, Long> counts = expired.stream()
                .collect(Collectors.groupingBy(
                        job -> job.execution().status(),
                        () -> new EnumMap<>(Status.class),
                        Collectors.counting()
                ));
        return counts.entrySet()
                .stream()
                .map(entry -> "• " + stage(entry.getKey()) + " " + entry.getValue() + "건")
                .collect(Collectors.joining("\n"));
    }

    /** 단계 이름과 원인이 있을 가능성이 가장 큰 곳이다. 출시 첫날 장애는 QUEUED에서 worker DB 접속 실패였다. */
    private static String stage(Status status) {
        return switch (status) {
            case PENDING -> "전송 전 `PENDING` → API 서버, SQS 확인";
            case QUEUED -> "큐 대기 `QUEUED` → 워커 배포, DB 접속 확인";
            case PROCESSING -> "AI 처리 중 `PROCESSING` → AI 응답 시간 확인";
            case RETRY_WAIT -> "재시도 대기 `RETRY_WAIT` → 마지막 오류 코드 확인";
            // 조회 조건이 진행 중 네 상태뿐이라 오지 않는다.
            default -> "`" + status.name() + "`";
        };
    }

    // ── 작업 목록: 최대 LISTED_JOBS건 ──

    private String jobLines() {
        String listed = expired.stream()
                .limit(LISTED_JOBS)
                .map(MealAnalysisTimeoutAlert::jobLine)
                .collect(Collectors.joining("\n"));
        int hidden = expired.size() - LISTED_JOBS;
        return hidden > 0 ? listed + "\n외 " + hidden + "건" : listed;
    }

    private static String jobLine(Job job) {
        String lastError = job.execution().lastErrorCode() == null
                ? "없음"
                : job.execution().lastErrorCode();
        return "`" + job.id() + "` · `" + job.execution().status() + "` · 시도 " + job.execution().attemptCount()
                + "회 · 마지막 오류 `" + lastError + "` · 접수 " + KST_FORMATTER.format(job.createdAt());
    }
}
