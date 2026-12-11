# social-service

Team-JEGL의 팔로우 관계 서비스입니다. Kotlin, Spring Boot, PostgreSQL, Kafka를 사용합니다.

## 관계 API

- 공개 계정은 즉시 팔로우됩니다. 비공개 계정은 대상 사용자가 요청을 승인하면 팔로우됩니다.
- `GET/PATCH /api/v1/me/social-settings`에서 `followApproval`을 관리합니다. 기본값은 `PUBLIC`이고, `PRIVATE`은 요청·승인 방식입니다. PATCH는 `application/merge-patch+json`을 사용합니다.
- 목록은 최신 생성 시각부터 조회하며, 같은 시각에는 ID로 순서를 결정합니다. 다음 페이지를 요청할 때 응답의 `nextCursor`를 그대로 전달합니다.
- 차단은 양방향 팔로우와 대기 요청을 해제합니다. 차단 중에는 양쪽 모두 팔로우와 요청 승인이 제한되며 동일한 `409 SOCIAL_RELATIONSHIP_BLOCKED`가 반환됩니다. 차단과 뮤트의 조회 범위는 설정한 본인입니다. 프로필 조회·검색 제한과 피드 필터 적용은 후속 범위입니다.

[OpenAPI 및 상위 계약의 스냅샷](contracts/openapi/social-service.openapi.yaml)을 참고하세요. 그룹과 초대 경로는 후속 범위입니다.

## 실행

Java 25와 PostgreSQL 18 및 Kafka가 필요합니다. 먼저 인접한 `platform-common` 저장소에서 CI에 고정된 리비전을 `./gradlew --no-daemon --max-workers=2 publishToMavenLocal`로 게시합니다.

| 환경 변수 | 용도 |
| --- | --- |
| `SOCIAL_DB_URL`, `SOCIAL_DB_USER`, `SOCIAL_DB_PASSWORD` | Flyway 및 서비스가 사용하는 social DB |
| `SOCIAL_JWT_ISSUER`, `SOCIAL_JWT_JWK_SET_URI`(선택) | OIDC 발급자 및 JWKS 주소 |
| `SOCIAL_KAFKA_BOOTSTRAP_SERVERS` | Kafka 주소. 로컬 기본값은 `localhost:9092` |

`./gradlew --no-daemon --max-workers=2 bootRun`으로 시작합니다. API에는 `social-service`를 audience로 하는 사용자 토큰과 `social.relationship:read` 또는 `social.relationship:write` scope가 필요합니다. 플랫폼 발급자를 사용하는 환경에서는 해당 scope와 audience를 발급자에서 지원해야 합니다.

사용자 존재 여부는 `user.profile.events`에서 로컬 DB로 동기화됩니다. 신규 DB에서 주제의 보존 구간을 재생하고도 기존 사용자의 이벤트가 없으면, 팔로우 등의 대상이 되기 전에 프로필 이벤트를 보충해야 합니다.

트랜잭션에서 저장한 관계 이벤트는 D-V41-25에 따라 `social.relationship.events`로 전달합니다.

- Outbox는 **at-least-once**로 전달하며, 같은 파티션 키 안에서 각 이벤트의 최초 발행 순서를 보장합니다.
- 리스가 다른 워커로 넘어간 뒤 이전 워커의 Kafka 전송이 완료되면 같은 CloudEvent `id`의 중복이 이후 이벤트보다 늦게 도착할 수 있습니다.
- 소비자는 CloudEvent `id`로 중복을 제거하고, 이벤트를 적용하기 전에 엔터티별 버전(또는 이에 준하는 순번)이 마지막으로 적용한 값보다 큰지 확인해야 합니다.

## 검증

Docker를 사용할 수 있는 환경에서 `./gradlew --no-daemon --max-workers=2 build`를 실행하면 PostgreSQL 통합 테스트와 정적 검사를 실행합니다. CI에서는 Secret scan도 별도로 실행합니다.
