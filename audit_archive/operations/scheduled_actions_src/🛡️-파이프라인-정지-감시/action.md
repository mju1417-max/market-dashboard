---
title: "🛡️ 파이프라인 정지 감시"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "5m"
---

# 무슨 일을 하는가

5분마다 도는 4개 파이프라인(업비트·한국주식·미국주식·우체국금융개발원)이 살아 있는지를 **대시보드 공개 파일 하나로** 확인한다. 파이프라인이 정상이면 `data/status.json`의 `generated_at`이 5분마다 갱신된다. 이 액션은 그 값이 **30분 이상 멈춰 있거나 파일을 받지 못하면** ntfy.sh 토픽으로 폰에 직접 경보를 보낸다.

- 감시 대상(공개): `https://mju1417-max.github.io/market-dashboard/data/status.json`
- 경보 채널: ntfy.sh 토픽 `pickle-watch-mju1417-7567de97` (계정 불필요, 폰 ntfy 앱에서 이 토픽을 구독하면 받는다)
- 잡는 고장: ① 대시보드 발행 중단(`research/.dashboard_pat` 만료 등 무성 실패) ② 5분 액션 미실행 ③ 액션 등록 해제 ④ GitHub Pages 장애
- **못 잡는 고장: 이 액션 자신이 도는 Pickle 플랫폼 전체가 멈추는 경우.** 그때는 같은 플랫폼의 감시도 함께 멈춘다. 외부 독립 감시(GitHub Actions 워크플로)가 그 자리를 메우는 별도 수단이며, 이 액션은 그 보조 수단이다.

# 회차(run)에 대해

`check.sh`가 모든 판단과 경보를 스스로 끝낸다. 정상(신선)일 때도, 정지·접속실패일 때도 `exit 1`로 끝나므로 **AI 회차는 열리지 않고 사용량도 0**이다. 이것이 의도된 설계다(경보는 ntfy가 하고, AI를 깨우면 무료 사용량만 나간다).

따라서 이 액션에서 회차가 열리는 경우는 예외적인 상황뿐이다. 그때는:

1. `state/last_check.json`(마지막 관측: 시각·나이·결과·HTTP 상태)과 `state/notified.json`(마지막 경보 시각)을 읽어 무슨 일이었는지 확인한다.
2. 실제 상태를 다시 확인한다: `status.json`의 `generated_at`, `scheduled-actions/*/meta.json`의 `last_started_run_at`/`next_run_at`, `research/.dashboard_pat` 파일 존재 여부.
3. 사용자에게 원인과 함께 짧게 알린다. 이미 ntfy 경보가 갔다면 같은 내용을 반복하지 말고 **원인과 조치**만 덧붙인다.
4. 스스로 고칠 수 있는 것이 없다고 판단되면 사용자에게 필요한 조치(토큰 재발급 등)를 구체적으로 제시한다. 사용자 승인 없이 토큰을 새로 만들거나 대시보드 게시 구조를 바꾸지 않는다.

경보는 같은 장애에서 60분에 1회만 나가도록 `state/notified.json`으로 억제한다. 장애가 길어지면 1시간마다 한 번씩 다시 온다.

# 경계

- 개인정보를 쓰지 않는다. 경보 본문은 `generated_at` 값과 점검 순서뿐이다.
- 이 액션은 읽기만 한다. 파이프라인 코드·DB·설정·다른 액션의 상태를 수정하지 않는다.
- 폴더를 지우면 감시가 끝난다. 잠시 멈추려면 `paused: true`를 frontmatter에 넣는다.
