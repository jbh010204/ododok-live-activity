package com.shamrock.ododok.liveactivity;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MealLiveActivitySweepExecutorTest {

    private MealLiveActivitySweepExecutor executor;

    @AfterEach
    void close() {
        if (executor != null) {
            executor.destroy();
        }
    }

    @Nested
    class 동시성 {

        @Test
        void 설정한_수를_넘겨_동시에_처리하지_않는다() {
            executor = started(3);
            InFlight inFlight = new InFlight();

            executor.runAll(users(12), userId -> inFlight.hold(50));

            assertThat(inFlight.max()).isEqualTo(3);
        }

        @Test
        void 동시성이_1이면_한_명씩_처리한다() {
            executor = started(1);
            InFlight inFlight = new InFlight();

            executor.runAll(users(5), userId -> inFlight.hold(10));

            assertThat(inFlight.max()).isEqualTo(1);
        }

        @Test
        void 사용자_처리는_가상_스레드에서_돈다() {
            executor = started(3);
            Set<Boolean> virtual = ConcurrentHashMap.newKeySet();

            executor.runAll(users(5), userId -> {
                virtual.add(Thread.currentThread().isVirtual());
                return 0;
            });

            assertThat(virtual).containsOnly(true);
        }
    }

    @Nested
    class 결과 {

        @Test
        void 모든_사용자가_끝나야_반환하고_보낸_수를_합친다() {
            executor = started(3);

            MealLiveActivitySweepExecutor.Outcome outcome = executor.runAll(users(7), userId -> 2);

            assertThat(outcome.pushed()).isEqualTo(14);
            assertThat(outcome.failed()).isZero();
        }

        @Test
        void 한_사용자의_예외는_그_사용자만_실패로_센다() {
            executor = started(3);
            List<UUID> users = users(4);
            UUID broken = users.get(1);

            MealLiveActivitySweepExecutor.Outcome outcome = executor.runAll(users, userId -> {
                if (userId.equals(broken)) {
                    throw new IllegalStateException("apns down");
                }
                return 1;
            });

            assertThat(outcome.pushed()).isEqualTo(3);
            assertThat(outcome.failed()).isEqualTo(1);
        }
    }

    @Nested
    class 설정 {

        @Test
        void 동시성은_1_이상_32_이하만_받는다() {
            assertThatThrownBy(() -> new LiveActivityProperties.Dispatch(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new LiveActivityProperties.Dispatch(33))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static MealLiveActivitySweepExecutor started(int concurrency) {
        var executor = new MealLiveActivitySweepExecutor(
                new LiveActivityProperties(Duration.ofMinutes(470), new LiveActivityProperties.Dispatch(concurrency)));
        executor.start();
        return executor;
    }

    private static List<UUID> users(int count) {
        return IntStream.range(0, count).mapToObj(ignored -> UUID.randomUUID()).toList();
    }

    /// 동시에 처리 중인 작업 수의 최댓값을 잰다.
    private static final class InFlight {
        private final AtomicInteger current = new AtomicInteger();
        private final AtomicInteger max = new AtomicInteger();

        int hold(long millis) {
            max.accumulateAndGet(current.incrementAndGet(), Math::max);
            try {
                Thread.sleep(millis);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                current.decrementAndGet();
            }
            return 0;
        }

        int max() {
            return max.get();
        }
    }
}
