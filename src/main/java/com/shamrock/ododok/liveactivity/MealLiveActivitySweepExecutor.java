package com.shamrock.ododok.liveactivity;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.function.ToIntFunction;

/**
 * 분당 스윕의 사용자 처리를 사용자마다 가상 스레드 하나로 실행하고, 동시에 도는 수는 permit으로 제한한다.
 * 사용자 사이는 동시에, 한 사용자 안은 넘겨받은 작업이 정한 순서대로 돈다. 모든 사용자가 끝나야 반환해
 * 다음 틱이 같은 사용자를 다시 집지 않게 한다.
 */
@Component
@RequiredArgsConstructor
class MealLiveActivitySweepExecutor implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(MealLiveActivitySweepExecutor.class);

    private final LiveActivityProperties properties;
    private ExecutorService executor;
    private Semaphore permits;

    /**
     * 한 명 처리는 대부분 APNs 응답 대기(블로킹 I/O)다. 가상 스레드는 기다리는 동안 OS 스레드를 놓아주므로
     * 스레드를 대기용으로 잡아 두지 않는다. 대신 상한은 스레드 수가 아니라 permit 수로 둔다 — 넘으면
     * CPU 할당량에 닿아 같은 시각의 API 요청과 CPU를 다투기 때문이다(application.yaml 동시성 주석).
     * permit은 공정 모드라 permit을 먼저 기다린 사용자가 먼저 처리된다. 기다리기 시작하는 순서는 가상 스레드
     * 스케줄에 따라 제출 순서와 조금 어긋날 수 있다 — 한 틱 안의 사용자 사이 순서는 계약이 아니다.
     */
    @PostConstruct
    void start() {
        executor = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("live-activity-sweep-", 0).factory());
        permits = new Semaphore(properties.dispatch().concurrency(), true);
    }

    /**
     * 사용자마다 {@code work}를 실행하고 모두 끝날 때까지 기다린다. 한 사용자의 예외는 그 사용자만 실패로 세고
     * 나머지는 계속 처리한다 — 한 명 때문에 같은 틱의 다른 사용자 카드가 밀리지 않게 하려는 것이다.
     */
    Outcome runAll(List<UUID> userIds, ToIntFunction<UUID> work) {
        List<Future<Integer>> futures = new ArrayList<>(userIds.size());
        for (UUID userId : userIds) {
            futures.add(executor.submit(() -> runWithPermit(userId, work)));
        }
        int pushed = 0;
        int failed = 0;
        for (int index = 0; index < futures.size(); index++) {
            try {
                pushed += futures.get(index).get();
            } catch (ExecutionException failure) {
                failed++;
                log.warn("LA 사용자 처리 실패 user={} error={}", userIds.get(index), failure.getCause().toString());
            } catch (InterruptedException interrupted) {
                // 종료 중이다. 남은 작업을 거두고 실패로 센 뒤 인터럽트를 되돌린다.
                futures.subList(index, futures.size()).forEach(future -> future.cancel(true));
                Thread.currentThread().interrupt();
                return new Outcome(pushed, failed + futures.size() - index);
            }
        }
        return new Outcome(pushed, failed);
    }

    /// permit을 얻은 뒤에만 처리한다. 대기 중 인터럽트(종료)는 예외로 올라가 그 사용자의 실패로 센다.
    private int runWithPermit(UUID userId, ToIntFunction<UUID> work) throws InterruptedException {
        permits.acquire();
        try {
            return work.applyAsInt(userId);
        } finally {
            permits.release();
        }
    }

    /**
     * 종료 때 진행 중인 사용자 처리를 인터럽트한다. 가상 스레드는 소켓에서 기다리다 인터럽트되면 그 소켓을 닫는다
     * (플랫폼 스레드는 닫지 않았다). 그래서 APNs를 보낸 뒤 결과 저장이 끊길 수 있고, 그 사용자는 다음 기동의
     * 틱이 같은 상태를 다시 보낸다. 종료 때만 생기는 일이고 중복 갱신은 카드에 같은 내용을 덮어쓸 뿐이다.
     */
    @Override
    public void destroy() {
        executor.shutdownNow();
    }

    record Outcome(int pushed, int failed) {
    }
}
