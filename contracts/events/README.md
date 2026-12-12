# social-service 이벤트

Outbox 전달과 소비자 규칙은 [E1 이벤트 일반 규칙](../../README.md#이벤트-일반-규칙)을 따른다(D-V41-25). E1-D09는 2026-12-11 사용자 승인으로 확정됐다.

## E1-D09 분류 및 main 구현 상태

| 이벤트 (`social.*`) | 분류와 이유 | 계약 및 적용 규칙 | Inbox | DLT | 재처리 정책 |
|---|---|---|---|---|---|
| `relationship.follow-requested` | 상태 변경. 늦은 요청이 성립·해제 이후 대기 상태를 되살린다 | `relationshipId`별 v2 `version` | 미구현 | 미구현 | 미구현 |
| `relationship.follow-created` | 상태 변경. 늦은 성립이 해제된 팔로우를 되살린다 | `relationshipId`별 v2 `version` | 미구현 | 미구현 | 미구현 |
| `relationship.follow-deleted` | 상태 변경. 예전 해제가 같은 ID의 새 팔로우를 지울 수 있다 | `relationshipId`별 v2 `version` | 미구현 | 미구현 | 미구현 |
| `relationship.block-created` | 상태 변경. 늦은 생성이 해제된 차단을 되살린다 | `blockId`별 v2 `version` | 미구현 | 미구현 | 미구현 |
| `relationship.block-deleted` | 상태 변경. 차단 수명주기를 종료하며 역순 적용 시 이전 생성이 종료 상태를 덮는다 | `blockId`별 v2 `version` | 미구현 | 미구현 | 미구현 |
| `group.created` | 독립 발생 사실. 그룹별 최초 생성 기록을 한 번 남기며 현재 그룹 설정·멤버십을 덮어쓰지 않는 용도다 | v1 유지, CloudEvent `id`만 중복 제거 | 해당 없음 | 해당 없음 | 해당 없음 |
| `group.invitation-created` | 상태 변경. 늦은 초대 생성이 이미 수락·만료된 초대를 대기 상태로 되돌릴 수 있다 | `invitationId`별 v2 `version` | 해당 없음 | 해당 없음 | 해당 없음 |
| `group.member-joined` | 상태 변경. 늦은 가입이 탈퇴한 구성원을 복구할 수 있다 | `groupId` + `userId`별 v2 `version` | 해당 없음 | 해당 없음 | 해당 없음 |
| `group.member-left` | 상태 변경. 예전 탈퇴가 재가입한 구성원을 지울 수 있다 | `groupId` + `userId`별 v2 `version` | 해당 없음 | 해당 없음 | 해당 없음 |
| `group.role-changed` | 상태 변경. 늦은 역할 변경이 현재 권한을 덮어쓴다 | `groupId` + `userId`별 v2 `version` | 해당 없음 | 해당 없음 | 해당 없음 |

상태 변경 9종은 v2의 필수 `data.version`을 사용하며 같은 엔터티의 이벤트 종류는 버전을 공유한다. 독립 발생 사실 예외는 `group.created.v1` 1종에만 적용한다. 조회 모델은 이 이벤트로 해당 그룹 기록이 없을 때만 한 번 삽입할 수 있다. 기존 기록의 덮어쓰기는 금지한다. `group.updated` 또는 `group.deleted`를 도입하면 `group.created`도 같은 `groupId`별 버전 체계로 옮긴다. 그룹 이벤트의 파티션 키는 계속 `groupId`다. 차단은 개별 `blockId`로 적용하고, 쌍 단위 조회 결과는 활성 차단 ID의 집합으로 계산한다. 해제 이벤트는 자신의 `blockId`만 종료하므로 파티션이 다른 새 차단을 지우지 않는다. 차단의 비공개 및 `reason=BLOCKED` 알림 금지 규칙을 적용한다.

Inbox·DLT·재처리는 대상 이벤트의 소비자 정책이다. main에서 발행하는 이벤트에 해당 소비자 경로가 없으면 미구현, 계약만 있고 생산 경로도 없으면 해당 없음으로 표시했다. 근거와 생산자 재시도 범위는 [공통 검증 기록](../../VERIFICATION.md#5-e1-d09-이벤트-분류와-main-대조)에 있다.
