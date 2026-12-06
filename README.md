# 오도독 서버: 핵심 코드 발췌

오도독 서버 저장소(비공개)에서 포트폴리오 사례에 해당하는 코드만 옮겼습니다.
발췌본이라 이 저장소만으로는 빌드되지 않습니다.

- [사례 1. 음식 사진 분석](#사례-1-음식-사진-분석) (포트폴리오 2~3쪽)
- [사례 4. 잠금화면 카드(Live Activity) 분당 발송](#사례-4-잠금화면-카드live-activity-분당-발송) (포트폴리오 8~9쪽)

## 사례 1. 음식 사진 분석

AI 분석이 늦거나 실패해도 식사 기록은 지키고, 같은 작업이 두 워커에 가도 결과는 한 번만 반영합니다.

| 포트폴리오 | 코드 |
|---|---|
| 사진 업로드 기록, 분석 작업, 아웃박스 이벤트를 한 트랜잭션으로 저장 | [분석 작업과 아웃박스 저장](src/main/java/com/shamrock/ododok/mealanalysis/job/MealAnalysisRequestService.java#L27-L54) |
| 처리 중(PROCESSING)인 작업만 완료로 바꾸는 조건부 UPDATE | [종료 SQL](src/main/java/com/shamrock/ododok/mealjob/MealJobRepository.java#L165-L173), [처리권 확인](src/main/java/com/shamrock/ododok/mealjob/MealJobs.java#L205-L215) |
| 어느 워커가 먼저 끝내든 결과는 한 번만 반영 | [결과 저장과 완료를 한 트랜잭션으로](src/main/java/com/shamrock/ododok/mealanalysis/job/MealAnalysisJobExecutionTransaction.java#L56-L103) |
| 일시적인 AI 장애는 15초 간격으로 최대 3회 | [재시도 판정](src/main/java/com/shamrock/ododok/mealjob/MealJobs.java#L448-L464), [설정](config/meal-photo-analysis.yaml#L13-L24) |
| 제한 시간을 넘긴 작업은 서버가 실패 처리하고 알림 | [스케줄러](src/main/java/com/shamrock/ododok/mealanalysis/timeout/MealAnalysisTimeoutScheduler.java#L42-L91), [실패 처리](src/main/java/com/shamrock/ododok/mealjob/MealJobs.java#L429-L446), [알림 메시지](src/main/java/com/shamrock/ododok/mealanalysis/timeout/MealAnalysisTimeoutAlert.java) |
| 검증 | [처리 시간 초과 테스트](src/test/java/com/shamrock/ododok/mealanalysis/timeout/사진_분석_처리시간_초과_테스트.java) |

포트폴리오의 UPDATE 예시는 상태 조건만 보여 줍니다. 실제 SQL은 상태와 함께 처리권 토큰과 시도 횟수도 확인합니다. 이전 워커의 늦은 실패 보고가 새 시도를 덮지 않게 하기 위해서입니다.

## 사례 4. 잠금화면 카드(Live Activity) 분당 발송

사용자 한 명 처리 시간의 대부분이 APNs 응답 대기라서, 사용자 사이를 병렬로 처리하되 동시에 일하는 수는 permit으로 제한했습니다.

| 포트폴리오 | 코드 |
|---|---|
| 계측: 사용자 한 명 처리 160ms 중 149ms가 APNs 응답 대기 | [단계별 시간 기록](src/main/java/com/shamrock/ododok/liveactivity/MealLiveActivityMetrics.java#L129-L137), [단계 측정과 느린 처리 로그](src/main/java/com/shamrock/ododok/liveactivity/MealLiveActivityDispatchService.java#L159-L200) |
| 사용자 사이는 병렬, 한 사용자 안의 발송 순서는 유지 | [분당 스윕](src/main/java/com/shamrock/ododok/liveactivity/MealLiveActivityDispatchService.java#L40-L62), [한 사용자의 발송](src/main/java/com/shamrock/ododok/liveactivity/MealLiveActivityDispatchService.java#L135-L157) |
| 가상 스레드와 세마포어(permit 3) | [실행기 생성](src/main/java/com/shamrock/ododok/liveactivity/MealLiveActivitySweepExecutor.java#L35-L47), [permit을 얻은 뒤에만 처리](src/main/java/com/shamrock/ododok/liveactivity/MealLiveActivitySweepExecutor.java#L76-L84) |
| 동시 처리 수 3 산정(0.25 vCPU × 60% × (1 + 150ms ÷ 8ms)) | [동시성 설정과 산정식](config/application.yaml#L6-L18), [설정 검증](src/main/java/com/shamrock/ododok/liveactivity/LiveActivityProperties.java#L28-L40) |
| 한 사용자가 실패해도 같은 분의 다른 사용자는 계속 처리 | [runAll](src/main/java/com/shamrock/ododok/liveactivity/MealLiveActivitySweepExecutor.java#L49-L74) |
| 배치 중단, 발송 장애, 갱신 지연 알림 | [Grafana 알림 규칙](infra/grafana/live-activity-sweep.yaml) |
| 검증 | [동시성 상한과 가상 스레드 테스트](src/test/java/com/shamrock/ododok/liveactivity/MealLiveActivitySweepExecutorTest.java) |
