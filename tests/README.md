# tests

단위 시험과 통합 시험 폴더. banker init-dir 이 만든 틀이다.

| 폴더 | 둘 것 |
|---|---|
| `tests/unit/` | 단위 시험. 외부 서비스 없이 빠르게 끝나는 것 |
| `tests/integration/` | 통합 시험. 시험 DB(`test_db_url`)나 OCI dev 버킷(`oci_dev_storage`)이 필요한 것 |

- 이 저장소의 분류 규칙은 `tests/AGENTS.md` 에 있다. 픽스처 closure에 `test_db_url` 이나 `oci_dev_storage` 가 있거나 `@pytest.mark.integration`, `@pytest.mark.requires_db` 가 붙은 시험만 `tests/integration/` 에 둔다. `tests/unit/conftest.py` 가 이 규칙을 검사해, 어긋난 단위 시험이 있으면 실행을 멈추고(종료 4) 그 시험을 알려 준다. 로컬 HTTP 서버나 임시 파일을 쓰는 시험도 DB와 객체 저장소가 필요 없으면 `tests/unit/` 에 둔다
- 객체 저장소 시험은 셸에서 `TEST_OCI_BUCKET` 으로 dev 버킷을 줄 때만 돈다. 없으면 이유와 함께 skip 된다. 운영 버킷은 주지 않는다(`docs/oci-object-storage.md`)

- 실행: `./tests/run.sh`(Windows `tests\run.cmd`). 스위트 이름을 주면 그것만(`./tests/run.sh unit`)
- 스위트 설정: `tests.conf` 에 `<스위트>=<명령>`. 프로젝트 폴더에서 셸로 실행
- 출력: 스위트마다 한 줄(`PASS unit (1.2s)`, `FAIL integration (0.3s, 종료 1)`). 실패하면 그 출력의 마지막 20줄, 끝에 요약 한 줄
- 시간 한도: 스위트마다 600초. `tests.conf` 의 `timeout=<초>` 나 환경 변수 `TESTS_TIMEOUT_SECONDS`(우선)로 바꿈. 넘으면 `FAIL <스위트> (600.0s, timeout 600초)` 와 그 스위트의 프로세스 트리 종료(Windows 는 System32 의 `taskkill.exe`). 그래서 `timeout` 은 스위트 이름으로 못 씀
- 종료 코드: 0 모두 통과, 1 실패 있음, 2 설정 없음(실행할 명령 없음 포함), 3 Node 18 이상 없음
- 시험은 결과를 간결하게 출력하도록 쓴다. 통과는 조용히, 실패는 무엇이 왜 틀렸는지 한두 줄로
