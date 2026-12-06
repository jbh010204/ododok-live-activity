package com.shamrock.ododok.mealanalysis.job;

import com.shamrock.ododok.mealanalysis.messaging.MealAnalysisPipelineProperties;
import com.shamrock.ododok.mealanalysis.observation.AnalysisLocale;
import com.shamrock.ododok.mealanalysis.outbox.MealWorkOutbox;
import com.shamrock.ododok.mealjob.MealJobs;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

/**
 * 사진 업로드 완료(AVAILABLE)를 저장하는 트랜잭션에서 사진 분석 작업과 outbox 이벤트를 함께 만든다.
 * worker는 이 작업 ID로 사진을 분석한다. 업로드 완료 API는 AI 응답을 기다리지 않는다.
 */
@Service
@RequiredArgsConstructor
public class MealAnalysisRequestService {

    private final MealJobs jobs;
    private final MealWorkOutbox outbox;
    private final MealAnalysisPipelineProperties properties;

    /** 같은 식사의 중복 요청은 DB 고유 제약으로 거절하며, 새 작업을 저장한 경우에만 발행 이벤트를 만든다. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void request(
            UUID mealRecordId,
            UUID mealPhotoId,
            int photoGeneration,
            String analysisLocale,
            Instant now
    ) {
        if (!properties.enabled()) {
            return;
        }
        UUID jobId = UUID.randomUUID();
        AnalysisLocale locale = AnalysisLocale.resolve(analysisLocale, null);
        var job = MealJobs.Job.food(
                jobId,
                mealRecordId,
                mealPhotoId,
                photoGeneration,
                locale.code(),
                now
        );
        // 조회로 먼저 판단하지 않는다. 동시에 들어온 요청도 INSERT의 고유 제약으로 한 작업만 저장한다.
        if (!jobs.enqueue(job)) {
            return;
        }
        outbox.requestAnalysis(jobId, now);
    }
}
