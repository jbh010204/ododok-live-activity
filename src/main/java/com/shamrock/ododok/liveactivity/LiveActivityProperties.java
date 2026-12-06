package com.shamrock.ododok.liveactivity;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * Live Activity 수명과 분당 발송 설정. ActivityKit은 시작 후 8시간이 지나면 액티비티를 스스로 끝내므로,
 * 그보다 조금 앞에서 서버가 end 후 새로 시작해 카드가 조용히 사라지지 않게 한다.
 * 스케줄러 on/off와 cron은 application.yaml에서 직접 읽는다(ododok.live-activity.scheduler.*).
 */
@ConfigurationProperties(prefix = "ododok.live-activity")
record LiveActivityProperties(Duration maxLifetime, Dispatch dispatch) {

    LiveActivityProperties {
        if (maxLifetime == null) {
            maxLifetime = Duration.ofMinutes(470);
        }
        if (maxLifetime.isNegative() || maxLifetime.isZero()) {
            throw new IllegalArgumentException("ododok.live-activity.max-lifetime은 0보다 커야 한다.");
        }
        if (dispatch == null) {
            throw new IllegalArgumentException("ododok.live-activity.dispatch 설정이 필요하다.");
        }
    }

    /**
     * 분당 스윕에서 동시에 처리할 사용자 수. 1이면 한 명씩 순서대로 처리한다.
     * 한 명 처리는 대부분 APNs 응답 대기라 겹칠수록 빨라지지만, CPU 할당량에 닿으면 더 늘려도 빨라지지 않는다.
     */
    record Dispatch(int concurrency) {
        static final int MAX_CONCURRENCY = 32;

        Dispatch {
            if (concurrency < 1 || concurrency > MAX_CONCURRENCY) {
                throw new IllegalArgumentException(
                        "ododok.live-activity.dispatch.concurrency는 1 이상 " + MAX_CONCURRENCY + " 이하여야 한다.");
            }
        }
    }
}
