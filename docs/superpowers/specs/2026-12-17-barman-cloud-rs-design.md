# barman-cloud Rust 재작성 (RIIR) 설계

## 배경과 목적

- ChainShift 은 CNPG + `plugin-barman-cloud`(v0.16.0) 로 PostgreSQL 을 Cloudflare R2 에 백업한다(pg-prod 900Gi, pg-dev, harbor-pg).
- 전체 백업이 너무 느리다. 원본 `barman-cloud-backup` 이 tar 생성·압축을 Python 단일 프로세스로 한다.
  - prod `compression: gzip`(tarfile 내장, 싱글 코어).
  - zstd 는 `zstandard` 기본값(싱글 코어)이고, 조각 크기가 들쭉날쭉한 multipart 를 R2 가 거부하는 버그(barman #954, upstream 수정 계획 없음)로 R2 에서 못 쓴다.
- **압축은 필수.**
- 사용자 결정: 포크(`myyrakle/barman`, 브랜치 `myyrakle`)에서 **우리에게 필요 없는 코드는 모두 지우고**, CNPG sidecar 가 쓰는 기능만 **전부 Rust 로** 옮긴다. sidecar 이미지는 Python 없는 Rust 단일 바이너리로 **매우 가볍게** 만든다.

## 목표 / 비목표 / 실패 조건

목표
- CNPG 플러그인이 sidecar 안에서 실행하는 8개 명령을 같은 이름·같은 CLI·같은 종료 코드·같은 출력으로 구현한다.
  - `barman-cloud-backup`, `barman-cloud-backup-list`, `barman-cloud-backup-show`, `barman-cloud-backup-delete`, `barman-cloud-restore`, `barman-cloud-wal-archive`, `barman-cloud-wal-restore`, `barman-cloud-check-wal-archive`
- 저장 형식은 원본 barman 3.21 과 **양방향 호환**:
  - Rust 가 쓴 백업·WAL 을 원본 Python 이 읽고 복원할 수 있다(롤백 가능).
  - 원본 Python 이 이미 R2 에 써 둔 백업(prod gzip 베이스 백업, zstd WAL)을 Rust 가 읽고 복원할 수 있다.
- 백업: 멀티스레드 zstd, R2 호환 고정 크기 multipart, 병렬 업로드.
- 이미지: distroless/static 기반 + PG 클라이언트 라이브러리 없이(순수 Rust PG 드라이버). 목표 수십 MB 이하.

비목표
- barman 서버(rsync/SSH/pg_basebackup, `barman` CLI, `barman.conf`), Azure Blob, GCS, 스냅샷 백업, hook script 모드, 증분 백업, WarehousePG — 코드째 삭제.
- 쓰기 압축 bzip2/snappy/lz4 — 미지원(인자로 받으면 에러). **읽기**는 우리 R2 에 실제 있는 형식(gzip, zstd, 무압축)만 필수.
- SSE-KMS/SSE-C, `--max-bandwidth` — 미지원(에러).
- upstream 기여.

실패 조건 (돌아가도 실패)
- Rust 로 만든 백업을 CNPG 복원했을 때 데이터가 다르거나 PG 가 기동하지 않는다.
- 기존 Python 백업을 Rust `barman-cloud-restore` 로 복원 못 한다.
- 백업이 실패했는데 `status=DONE` 이 남는다. WAL 보관 실패를 성공으로 보고한다(데이터 유실).
- CNPG 가 출력(JSON)이나 종료 코드를 잘못 해석해 백업 목록·보관정책·복원이 틀어진다.

## 방식 (Approaches)

| 방식 | 판단 |
|---|---|
| 포크 패치(zstd threads + PR #1161) | 작지만 Python 그대로. 사용자가 RIIR 선택 |
| A 백업만 Rust + 나머지 Python | sidecar 에 Python 이 남아 무거움 |
| B PyO3 로 업로드 핵심만 Rust | 우리 운영에서 이 경로를 쓰는 소비자가 없음(sidecar 는 CLI 를 exec) |
| **C 필요한 것만 남기고 전부 Rust** | **채택.** sidecar 가 쓰는 8개 명령만, S3(R2) 만 |

## CNPG 와의 계약 (원본·Go 라이브러리 기준으로 그대로 지킬 것)

CNPG 쪽 호출부: `github.com/cloudnative-pg/barman-cloud` v0.7.0 (`pkg/backup`, `pkg/archiver`, `pkg/restorer`, `pkg/command`, `pkg/catalog`)와 `plugin-barman-cloud` `internal/cnpgi/{common/wal.go,instance/backup.go,instance/retention.go,restore/restore.go}`.

- 공통 인자: `--endpoint-url`, `--cloud-provider aws-s3`, `--addressing-style`, `--tags k,v...`, `--history-tags`, 위치인자 `<destinationPath s3://bucket/path> <serverName>`, `-v/-q`. 자격증명은 환경변수(`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_DEFAULT_REGION`/`AWS_REGION`). 그 밖 원본 인자는 파싱하되, 우리 범위 밖이면 명확한 에러.
- 종료 코드: 원본 `barman/clients/cloud_cli.py` 의 `OperationErrorExit=1, NetworkErrorExit=2, CLIErrorExit=3, GeneralErrorExit=4` 와, wal-restore 의 `1=버킷/WAL 없음, 2=연결 오류, 3=잘못된 WAL 이름, 4=일반` 을 그대로.
- `barman-cloud-backup-list --format json` / `barman-cloud-backup-show --format json`: Go `catalog.BarmanBackup` 이 파싱하는 필드·형식(날짜 문자열 포맷 포함)을 원본과 동일하게. 골든 테스트로 고정.
- `barman-cloud-backup-delete --retention-policy "RECOVERY WINDOW OF Nd"` 와 `--backup-id`: 원본 `retention_policies.py`·`CloudBackupCatalog` 의미 그대로(keep annotation, WAL 정리 포함).
- `barman-cloud-wal-restore`: 플러그인이 병렬 prefetch·spool·end-of-wal-stream 을 Go 쪽에서 처리한다. Rust 는 단일 WAL(또는 `.history`, `.partial`, `.backup`) 다운로드·압축 해제·종료 코드만 정확하면 된다. 압축 형식은 키 확장자로 판별(원본 `_identify_cloud_compression`).
- `barman-cloud-wal-archive`: 압축(우리 설정 zstd), 키 배치 `<path>/<server>/wals/<타임라인+로그 16자>/<WAL>[.zst]`, 이미 있으면 동일 내용일 때 성공(원본 규칙 확인), `--history-tags`.
- `barman-cloud-check-wal-archive`: 원본과 같은 판정(빈 아카이브인지, 타임라인 충돌).

## 저장 형식 (원본 barman 3.21 기준)

키
- `<path>/<server>/base/<backup_id>/backup.info`
- `<path>/<server>/base/<backup_id>/data.tar[.gz|.zst]`, tablespace 는 `<oid>.tar[...]`, 크기 초과 분할 `data_0001.tar.zst` (`_build_dest_name` 규칙).
- `<path>/<server>/wals/<hash_dir>/<wal>[.gz|.zst|...]`
- `backup_id` = 로컬 시각 `%Y%m%dT%H%M%S`.

tar (쓰기)
- PAX. 순서: tablespace 들 → PGDATA → `global/pg_control` → PGDATA 밖 설정 파일 → (stop 후) `backup_label` → EOF.
- 읽는 중 잘린 파일은 0 패딩, 사라진 파일·디렉터리는 건너뜀. 제외 규칙은 `PGDATA_EXCLUDE_LIST + EXCLUDE_LIST`, `get_tablespace_filters`, `path_allowed` 그대로.
- 원본 Python `tarfile` 이 읽을 수 있으면 된다(바이트 동일성 불요).

압축
- 쓰기 zstd: libzstd 멀티스레드 **단일 프레임**(`nbWorkers`). 원본 `zstandard` 스트리밍 복원과 호환. 레벨 기본 3. 스레드 기본값은 아래 "자원".
- 쓰기 gzip: 지원하되 싱글스레드(원본 tarfile `r|gz` 가 다중 멤버를 못 읽을 가능성이 높아 병렬화 안 함). **prod 는 zstd 로 전환하는 것이 성능 목표의 전제.**
- 무압축: 지원.
- 읽기: gzip, zstd, 무압축 필수. bzip2/snappy/lz4 는 해당 객체를 만나면 명확한 에러.

multipart (R2)
- 마지막 조각 외 **모든 조각 크기 동일**. 크기 계산은 원본 `CloudUploadController` 식 유지.
- 동시 업로드 `--jobs`(기본 2). 실패 시 abort.

`backup.info`
- 원본 `barman/infofile.py` `FieldListFile` 형식 그대로(필드 목록·순서·None·날짜 포맷).
- Python `repr` 필드(`backup_label`, `copy_stats`, `included_files`, `tablespaces`, `children_backup_ids` 등): Rust 에 Python 리터럴 **생성기와 파서**를 둔다(기존 Python 백업을 읽어야 하므로 파서도 필요). `ast.literal_eval` 이 이해하는 부분집합(문자열·숫자·None·True/False·list·tuple·dict, namedtuple 형태 `Tablespace(name=..., oid=..., location=...)` 포함 — 실제 저장 형태는 원본 코드로 확인).

## 백업 흐름 (원본 `CloudBackup.coordinate_backup` + `ConcurrentBackupStrategy` 이식)

1. PG 접속(`application_name=barman_cloud_backup`, `build_conninfo` 동일). 최소 버전 확인. SQL 은 `barman/postgres.py` 의 쿼리를 문자 그대로.
2. backup_info: backup_id, server_name=`cloud`, systemid, `_pg_get_metadata` 항목(pgdata, version, xlog_segment_size, config/hba/ident/included_files, tablespaces, data_checksums, summarize_wal, cluster_size).
3. `pg_backup_start`(15+) / `pg_start_backup`(이하) → begin_* .
4. status=STARTED 로 `backup.info` 업로드.
5. 데이터 업로드. 그동안 `--keepalive-interval`(기본 60s) 하트비트. 연결 끊김 = 실패.
6. `pg_backup_stop` → backup_label, end_*. `pg_switch_wal()`(standby 면 생략).
7. restore point `barman_<backup_id>`.
8. `backup_label` 을 data tar 에 추가 → 종료 → complete.
9. copy_stats, status=DONE, backup_name, `backup.info` 최종 업로드.
- 실패 시 status=FAILED, error=`failure <action> (<첫 줄>)` 업로드 후 비 0 종료.

## 복원 흐름 (`barman-cloud-restore`)

- 원본 `cloud_restore.py` 의 의미: 백업 ID/이름/`latest` 해석, `--tablespace`, 대상 디렉터리 검증(비어 있어야 함), tar 를 스트리밍 다운로드·해제(읽기-앞서 버퍼로 다운로드와 해제를 겹침), tablespace 링크 처리.
- 압축 해제는 스트리밍(전체를 디스크에 받지 않음).

## 코드 배치

포크 레포 `myyrakle/barman`, 브랜치 `myyrakle`.
- Python 소스·테스트·docs·패키징(`src/`, `tests/`, `docs/`(이 설계 문서 제외), `pyproject.toml`, `uv.lock`, `scripts/`, `.github/` 의 Python 워크플로)을 삭제한다. `LICENSE`(GPL-3, 파생물이라 Rust 코드도 GPL-3)·`AUTHORS` 는 유지. README 는 새로 쓴다.
- 원본 Python 은 **호환성 테스트 오라클**로만 쓴다: 테스트 환경에서 `pip install barman[cloud]==3.21.0` 으로 설치해 교차 검증. 레포에 소스를 두지 않는다.

```
Cargo.toml                 # workspace
crates/
  core/                    # S3 클라이언트, multipart, 압축, tar 읽기/쓰기, backup.info, Python 리터럴, 카탈로그, 보관정책, WAL 이름 계산
  cli/                     # 단일 바이너리 barman-cloud (argv[0] 으로 8개 명령 분기, 심볼릭 링크 8개)
tests/compat/              # docker-compose: PG 17 + MinIO + 원본 barman(Python) 오라클
Dockerfile                 # sidecar 이미지
```
- 크레이트 선택은 빌더 재량(예: `aws-sdk-s3` 또는 경량 S3 클라이언트, `tokio-postgres`, `zstd`(zstdmt), `flate2`, `tar` 또는 자체 구현).

## sidecar 이미지

- 원본 `plugin-barman-cloud/containers/Dockerfile.sidecar` 는 Go `manager` 바이너리(instance 플러그인)와 Python barman-cloud 를 함께 넣는다. 우리 이미지는 **같은 Go `manager` 바이너리 + Rust `barman-cloud` 바이너리와 8개 링크**만 넣는다(base: distroless static 또는 scratch + CA 인증서). Go manager 는 upstream v0.16.0 을 그대로 빌드한다.
- 플러그인은 `SIDECAR_IMAGE` 를 플러그인 배포(`cnpg-system/barman-cloud`) 하나에 지정하므로 이미지 교체는 **세 클러스터에 동시에** 적용된다. 그래서 클러스터에 올리기 전에 아래 3단계 검증을 모두 통과해야 하고, 롤백은 `SIDECAR_IMAGE` 를 원본으로 되돌리는 것이다(양방향 호환이 전제).

## 자원

- DB 노드 `azure-vm-db-*` 8코어/64GiB, sidecar 는 CPU limit 없음. PG 와 나눠 쓰므로 zstd 스레드 기본 4, `--jobs` 는 CNPG 설정값. 환경변수(`instanceSidecarConfiguration.env`)로 스레드·레벨 조절.
- 메모리: 대략 `(jobs + 2) * chunk_size` + zstd 작업 버퍼 이내.

## 검증

1. 단위·골든: tar, Python 리터럴 왕복, `backup.info`(원본 Python 이 만든 파일 다수를 픽스처로), list/show JSON, 보관정책 판정, WAL 이름·hash_dir.
2. 교차 호환(docker-compose, PG 17 + MinIO + 원본 barman 3.21):
   - Rust 백업 → Python list/show/restore → PG 기동 → 데이터 체크섬 일치.
   - Python 백업(gzip, zstd) → Rust list/show/restore → 일치.
   - Rust WAL archive → Python wal-restore, Python WAL archive → Rust wal-restore 바이트 동일.
   - 보관정책 delete: 같은 카탈로그에서 Python 과 Rust 가 지우려는 대상이 동일(dry-run 비교).
   - 조각 크기 불변식 테스트(R2 규칙).
3. 로컬 kind + CNPG 1.30 + plugin v0.16.0 + MinIO 에서 우리 sidecar 이미지로 스케줄 백업, WAL 보관, `bootstrap.recovery` 복원, PITR 까지 e2e.
4. 그다음 클러스터 반영(별도 결정): R2 실측 시간 비교(기존 gzip 대비).

## 빌더에게 남긴 것

- 크레이트 선택, 비동기/스레드 구조, 에러 타입, 로그 문구, 환경변수 이름.
- 원본 소스에서 확인 가능한 세부(필드 순서, SQL, 제외 목록, 보관정책 계산)는 원본을 그대로 따른다.
