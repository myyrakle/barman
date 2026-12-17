# barman-cloud Rust 재작성 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** CNPG `plugin-barman-cloud` sidecar 가 쓰는 8개 `barman-cloud-*` 명령을 원본 barman 3.21 과 양방향 호환되는 Rust 단일 바이너리로 만들고, Python 없는 경량 sidecar 이미지를 만든다.

**Architecture:** `crates/core`(라이브러리: S3, 압축, tar, backup.info, Python 리터럴, WAL 이름, 카탈로그, 보관정책, PG 조율)와 `crates/cli`(multi-call 바이너리 `barman-cloud`, argv[0] 으로 명령 분기). 원본 Python barman 3.21 은 레포에 두지 않고 테스트 오라클로만 설치해 골든 픽스처 생성과 교차 검증에 쓴다.

**Tech Stack:** Rust stable(1.98), tokio, aws-sdk-s3(또는 동등 S3 클라이언트), tokio-postgres(rustls), zstd(feature `zstdmt`), flate2, clap, serde_json; 테스트: docker compose(PostgreSQL 17, MinIO), Python 3.12 venv `barman[cloud]==3.21.0`.

**Spec:** `docs/superpowers/specs/2026-12-17-barman-cloud-rs-design.md`

## Global Constraints

- 레포 `/Users/myyrakle/orca/barman`, 브랜치 `myyrakle`. 커밋 메시지에 Claude 공동저자 표기 금지.
- 라이선스 GPL-3 유지(`LICENSE`, `AUTHORS` 보존). 각 크레이트 `license = "GPL-3.0-or-later"`.
- 명령 이름: `barman-cloud-backup`, `barman-cloud-backup-list`, `barman-cloud-backup-show`, `barman-cloud-backup-delete`, `barman-cloud-restore`, `barman-cloud-wal-archive`, `barman-cloud-wal-restore`, `barman-cloud-check-wal-archive`.
- 종료 코드: 성공 0, `OperationErrorExit=1`, `NetworkErrorExit=2`, `CLIErrorExit=3`, `GeneralErrorExit=4`. wal-restore: `1=버킷/WAL 없음, 2=연결 오류, 3=잘못된 WAL 이름, 4=일반`. 원본 각 `clients/cloud_*.py` 의 예외→종료코드 매핑을 명령별로 그대로.
- 지원 클라우드: `--cloud-provider aws-s3` 만. 다른 값은 CLIErrorExit(3).
- 쓰기 압축: zstd(멀티스레드 단일 프레임, 레벨 기본 3, 스레드 기본 4), gzip(싱글), 무압축. bzip2/snappy/lz4 쓰기·읽기는 명확한 에러.
- multipart: 마지막 조각 외 모든 조각 크기 동일. 조각 크기 = `max(2 * max_archive_size / MAX_CHUNKS_PER_FILE(10000), MIN_CHUNK_SIZE(5 MiB), --min-chunk-size)`, `max_archive_size` 기본 100GB, S3 상한 `MAX_ARCHIVE_SIZE` 로 cap(원본 `aws_s3.py` 값).
- 환경변수: `BARMAN_RS_ZSTD_THREADS`(기본 4), `BARMAN_RS_ZSTD_LEVEL`(기본 3).
- 원본 동작의 세부(SQL, 제외 목록, 필드 순서, 보관정책 계산)는 `git show ee8e319f:src/barman/<file>` 로 원본을 보고 그대로 옮긴다. 원본 코드 위치는 각 태스크에 적는다.

## Review Focus

1. 기존 R2 의 Python 백업(prod gzip `data.tar.gz`, zstd WAL)을 Rust restore/wal-restore 가 읽는다 — Task 7, 9, 10 의 "Python 이 쓴 것을 Rust 가 읽기" 테스트.
2. 백업 중 PG 연결이 끊기거나 업로드가 실패하면 `backup.info` 가 FAILED 로 남고 비 0 종료 — Task 9 `backup_fails_marks_failed`.
3. WAL archive 대상 키에 이미 객체가 있을 때(재시도) 원본과 같은 판정(동일 내용이면 성공, 다르면 실패) — Task 8 `wal_archive_existing_same_ok` / `wal_archive_existing_diff_fails`.
4. 비 ASCII·따옴표·줄바꿈이 섞인 `backup_label`, 공백 포함 tablespace 경로의 Python repr 왕복 — Task 2 `pyrepr_matches_python`.
5. 백업 중 파일이 잘리거나 사라짐(PG 가 계속 쓰는 중) — Task 6 `tar_truncated_file_padded`, `tar_vanished_file_skipped`.

---

### Task 0: 레포 정리, 워크스페이스, 오라클 하네스

**Files:**
- Delete: `src/`, `tests/`, `docs/`(단 `docs/superpowers/` 유지), `scripts/`, `pyproject.toml`, `uv.lock`, `.python-version`, `.github/workflows/*`(Python 용), `TODO`, `INSTALL.md`, `RELNOTES.md`, `.hadolint.yaml`, `.markdownlint.yml`, `.yamllint.yml`
- Create: `Cargo.toml`(workspace), `crates/core/{Cargo.toml,src/lib.rs}`, `crates/cli/{Cargo.toml,src/main.rs}`, `README.md`(README.rst 대체), `.gitignore`(Rust)
- Create: `tests/compat/docker-compose.yml`(postgres:17, minio), `tests/compat/oracle/requirements.txt`(`barman[cloud]==3.21.0`, `boto3`), `tests/compat/env.sh`(MinIO 엔드포인트·자격증명·버킷 `test` export), `Makefile` 타깃 `compat-up`, `compat-down`, `oracle-venv`
- Create: `crates/core/tests/common/mod.rs` — `fn minio() -> Option<S3Target>`(환경변수 `BARMAN_RS_IT=1` 일 때만), `fn oracle(cmd: &str, args: &[&str]) -> std::process::Output`(venv 의 Python 명령 실행)

**Interfaces:**
- Produces: `crates/cli` 바이너리 이름 `barman-cloud`; `main` 은 `argv[0]` basename 또는 첫 인자(`barman-cloud <command> ...`)로 명령 선택, 모르는 명령은 종료 3. 명령 모듈 `crates/cli/src/cmd/<name>.rs` 의 `pub fn run(args: Vec<OsString>) -> i32`.
- Produces: 통합 테스트는 `BARMAN_RS_IT=1` 일 때만 실행(아니면 skip), `make compat-up && make oracle-venv` 선행.

- [ ] **Step 1:** 삭제 대상 제거, 워크스페이스·빈 크레이트 생성, `cargo build` 성공 확인.
- [ ] **Step 2: Write the failing test** `crates/cli/tests/dispatch.rs::unknown_command_exits_3` — `barman-cloud nope` 종료 코드 3, `barman-cloud-backup --help`(심볼릭 링크로 실행) 종료 0.
- [ ] **Step 3:** 디스패치 구현(8개 명령은 일단 "not implemented" 로 4 반환). `cargo test -p barman-cloud-cli` PASS.
- [ ] **Step 4:** `make compat-up && make oracle-venv && . tests/compat/env.sh && tests/compat/oracle/venv/bin/barman-cloud-backup-list --endpoint-url $S3_ENDPOINT s3://test/x pg` 가 종료 0(빈 목록) 출력 확인.
- [ ] **Step 5: Commit** `chore: Python 코드 제거, Rust 워크스페이스와 호환성 하네스`

### Task 1: S3 접근과 공통 CLI 인자

**Files:**
- Create: `crates/core/src/s3.rs`, `crates/core/src/cloud_args.rs`
- Test: `crates/core/tests/s3_it.rs`, `crates/core/src/cloud_args.rs`(단위)

**Interfaces:**
- Produces:
  - `pub struct CloudArgs { endpoint_url: Option<String>, cloud_provider: String, addressing_style: Option<String>, destination: String, server_name: String, tags: Vec<(String,String)>, history_tags: Vec<(String,String)>, verbose: i8 }` + `pub fn add_cloud_args(cmd: clap::Command) -> clap::Command` + `pub fn parse_cloud_args(m: &clap::ArgMatches) -> Result<CloudArgs, CliError>`. 원본 `clients/cloud_cli.py::create_argument_parser` 의 공통 인자와 `--tags`(`k,v` 쌍 반복, 원본 `add_tag_argument`) 형식.
  - `pub struct S3Target { bucket: String, prefix: String }` (`s3://bucket/prefix` 파싱, 원본 `CloudInterface.__init__` 의 path 처리와 동일: 앞뒤 `/` 정리).
  - `pub struct Store` — `async fn new(args:&CloudArgs, jobs: usize) -> Result<Store>`; `put(key, bytes, tags)`, `put_if_absent`(없으면 put, 있으면 `Err(Exists)`), `get_stream(key) -> impl AsyncRead`, `head(key) -> Option<u64>`, `list(prefix, delimiter: Option<&str>) -> Vec<Entry{key, size}>`, `delete_many(keys)`(1000개 배치), `multipart(key, part_size, tags) -> MultipartWriter`.
  - `pub struct MultipartWriter` — `async fn write(&mut self, buf:&[u8])`, `async fn finish(self) -> UploadStats`, `async fn abort(self)`. 내부 버퍼가 **정확히 part_size** 가 될 때마다 조각을 잘라 업로드(남는 바이트는 다음 조각으로), 동시 업로드 `jobs` 개. `UploadStats { start_time, end_time, parts: BTreeMap<u32,(start,end)>, size }`.
  - 에러 분류: `CloudError::{Network, NotFound, Other}` — 연결·타임아웃은 Network(→ 종료 2).
- Consumes: Task 0 하네스.

- [ ] **Step 1: Write the failing tests**
  - `cloud_args::parses_cnpg_backup_args` — `["--endpoint-url","http://m:9000","--cloud-provider","aws-s3","--tags","a,b","c,d","s3://bkt/dev","pg-dev"]` → endpoint, tags `[(a,b),(c,d)]`, `S3Target{bucket:"bkt",prefix:"dev"}`, server `pg-dev`.
  - `cloud_args::rejects_azure` — `--cloud-provider azure-blob-storage` → `CliError`.
  - `s3_it::multipart_parts_equal_size` — part_size 5 MiB, 3 MiB 단위 쓰기 7회(21 MiB) → MinIO `list_parts` 결과 크기 `[5,5,5,5,1] MiB`.
  - `s3_it::multipart_abort_leaves_no_object`.
- [ ] **Step 2:** 실패 확인 `cargo test -p barman-cloud-core cloud_args` / `BARMAN_RS_IT=1 cargo test -p barman-cloud-core --test s3_it`.
- [ ] **Step 3:** 구현. 자격증명은 SDK 기본 체인(env `AWS_ACCESS_KEY_ID` 등), region 없으면 `us-east-1`, `addressing_style=path` 면 force path style.
- [ ] **Step 4:** 테스트 PASS.
- [ ] **Step 5: Commit** `feat(core): S3 저장소와 고정 크기 multipart`

### Task 2: Python 리터럴 생성기·파서

**Files:**
- Create: `crates/core/src/pyliteral.rs`
- Test: `crates/core/tests/pyliteral.rs`, 픽스처 `crates/core/tests/fixtures/pyrepr/*.txt`(오라클 스크립트 `tests/compat/oracle/gen_pyrepr.py` 로 생성, 커밋)

**Interfaces:**
- Produces: `pub enum PyValue { None, Bool(bool), Int(i64), Float(f64), Str(String), List(Vec<PyValue>), Tuple(Vec<PyValue>), Dict(Vec<(PyValue,PyValue)>), DateTime(String) }`; `pub fn repr(v:&PyValue) -> String` (CPython 3 `repr` 규칙: 문자열은 `'` 를 기본, 문자열에 `'` 가 있고 `"` 가 없으면 `"`; `\\ \n \r \t` 와 비인쇄 문자는 `\xNN`/`\uNNNN` 이스케이프, 인쇄 가능한 비 ASCII 는 그대로; 1-튜플 `(x,)`; dict `{k: v}` 삽입 순서); `pub fn parse(s:&str) -> Result<PyValue>` (`ast.literal_eval` 부분집합 + `datetime.datetime(...)`/`datetime.timedelta(...)` 호출 형태가 `copy_stats` 에 있으면 그 문자열 원형 보존).

- [ ] **Step 1: Write the failing test** `pyrepr_matches_python` — 픽스처의 각 (Python 값 JSON, Python `repr` 출력) 쌍에 대해 `repr(from_json(v)) == expected` 이고 `parse(expected) == from_json(v)`. 케이스: 줄바꿈·작은따옴표·큰따옴표 둘 다·한글·탭이 든 `backup_label` 형태 문자열, `[('ts 1','16390','/var/lib/pg tbs')]`, `{'total_time': 12.5, 'copy_time_per_item': {'data': 3.0}}`, 빈 리스트, `None`.
- [ ] **Step 2:** FAIL 확인 `cargo test -p barman-cloud-core --test pyliteral`.
- [ ] **Step 3:** 구현.
- [ ] **Step 4:** PASS.
- [ ] **Step 5: Commit** `feat(core): Python 리터럴 repr/parse`

### Task 3: WAL 이름과 LSN 계산

**Files:**
- Create: `crates/core/src/xlog.rs` (원본 `src/barman/xlog.py`)
- Test: 같은 파일 단위 테스트 + `crates/core/tests/fixtures/xlog.json`(오라클 `gen_xlog.py` 로 생성)

**Interfaces:**
- Produces: `parse_lsn(&str)->u64`, `format_lsn(u64)->String`, `location_to_xlogfile_name_offset(lsn:&str, timeline:u32, seg_size:u64)->(String,u64)`, `is_any_xlog_file(name)->bool`, `is_history_file`, `is_backup_file`, `is_partial_file`, `is_wal_file`, `hash_dir(path)->String`, `decode_segment_name(name)->(tli,log,seg)`.

- [ ] **Step 1: Write the failing test** `xlog_matches_python` — 픽스처의 입력별로 원본 함수 결과와 동일(16MiB·64MiB 세그먼트, `00000002.history`, `000000010000000A000000FF.partial`, `...00000028.backup` 포함), 잘못된 이름은 `is_any_xlog_file == false`.
- [ ] **Step 2–4:** FAIL → 구현 → PASS (`cargo test -p barman-cloud-core xlog`).
- [ ] **Step 5: Commit** `feat(core): WAL 이름 계산`

### Task 4: backup.info 읽기·쓰기와 JSON 표현

**Files:**
- Create: `crates/core/src/backup_info.rs` (원본 `infofile.py` 의 `Field`, `FieldListFile.save/load`, `BackupInfo`, `to_dict/to_json`)
- Test: `crates/core/tests/backup_info.rs`, 픽스처 `crates/core/tests/fixtures/backup_info/<case>/{backup.info,show.json}`(오라클 `gen_backup_info.py`: 원본 `BackupInfo` 로 여러 케이스를 만들어 save 하고 `to_json` 을 덤프)

**Interfaces:**
- Consumes: `pyliteral::{PyValue, repr, parse}`.
- Produces: `pub struct BackupInfo { fields: BTreeMap<String, Option<String>> /* 원문 문자열 보존 */ , ... }` + 타입 접근자(`backup_id`, `status`, `begin_time: Option<DateTime<FixedOffset>>`, `end_time`, `begin_wal`, `end_wal`, `timeline`, `tablespaces: Option<Vec<Tablespace>>`, `backup_name`, `systemid`, `xlog_segment_size`, `compression`, `pgdata`…), `pub fn load(text:&str)->Result<BackupInfo>`, `pub fn save(&self)->String`(원본처럼 **속성 이름 알파벳 순** `name=value\n`, None 은 `None`, `_hide_if_null` 필드는 생략), `pub fn set(&mut self, name, PyValue|str)`, `pub fn to_show_json(&self)->serde_json::Value`(원본 `to_json`: `begin_time` 는 ctime 형식 `"Mon Jan  2 15:04:05 2006"`(Python `ctime()` 은 일자 공백 패딩), `begin_time_iso` 는 `isoformat()`, tablespaces 는 리스트의 리스트). `pub struct Tablespace { name, oid, location }`. 상수 `STATUS_{EMPTY,STARTED,FAILED,WAITING_FOR_WALS,DONE,SYNCING}` 원본 문자열.
  - datetime 출력 형식: Python `str(datetime)` (`2026-12-17 18:00:01.123456+00:00`, 마이크로초 0이면 생략).

- [ ] **Step 1: Write the failing tests**
  - `load_save_roundtrip_python_files` — 각 픽스처 `backup.info` 를 load→save 한 결과가 원본 바이트와 동일.
  - `show_json_matches_python` — `to_show_json` 이 `show.json` 과 같은 JSON 값.
  - `built_info_loads_in_python` (IT, 오라클) — Rust 로 필드를 set 해서 save 한 파일을 `python -c 'BackupInfo(...).load(...)'` 스크립트로 읽어 to_json 비교.
- [ ] **Step 2–4:** FAIL → 구현 → PASS.
- [ ] **Step 5: Commit** `feat(core): backup.info 직렬화`

### Task 5: 압축 쓰기·읽기

**Files:**
- Create: `crates/core/src/compression.rs`
- Test: `crates/core/tests/compression.rs`

**Interfaces:**
- Produces: `pub enum Compression { None, Gzip, Zstd }`, `fn from_cli(flag)`(`--gzip`→Gzip, `--zstd`→Zstd, 그 외 압축 플래그→`CliError`), `fn tar_suffix(&self)->&str`(`""`, `".gz"`, `".zst"`), `fn from_key_suffix(key)->Result<Compression>`(`.gz`/`.zst`/없음, `.bz2`/`.snappy`/`.lz4` 는 `Unsupported` 에러); `pub fn encoder<W: Write>(c, w) -> Box<dyn Write>`(zstd: `zstd::stream::Encoder` + `multithread(BARMAN_RS_ZSTD_THREADS)` + level `BARMAN_RS_ZSTD_LEVEL`, 단일 프레임; gzip: flate2 기본 레벨 = Python `tarfile` gzip 레벨 9 와 같게); `pub fn decoder<R: Read>(c, r) -> Box<dyn Read>`(zstd 다중 프레임 연속도 읽음, gzip 다중 멤버도 읽음 `MultiGzDecoder`).
  - WAL 용 확장자는 원본 `cloud.py` 의 매핑(`.gz`, `.zst` 등)과 같은 함수 사용.

- [ ] **Step 1: Write the failing tests**
  - `zstd_roundtrip_mt` — 64 MiB 무작위+반복 데이터, 스레드 4 → decode 동일, 출력이 단일 프레임(`zstd::zstd_safe::find_frame_compressed_size == 전체 길이`).
  - `python_reads_rust_zstd_tar` (IT) — Rust 로 압축한 tar 를 오라클 Python 의 원본 해제 경로(`barman.clients.cloud_compression` 의 zstd decompress 스트리밍 + `tarfile.open(mode="r|")`)로 열어 엔트리 일치.
  - `rust_reads_python_gzip` — 오라클이 `tarfile w|gz` 로 만든 파일을 decoder 로 읽기.
  - `unsupported_suffix_errors` — `x.tar.lz4` → `Unsupported`.
- [ ] **Step 2–4:** FAIL → 구현 → PASS.
- [ ] **Step 5: Commit** `feat(core): 압축 코덱`

### Task 6: tar 쓰기(순회·제외·잘림)와 tar 해제

**Files:**
- Create: `crates/core/src/tar_write.rs`, `crates/core/src/tar_read.rs`, `crates/core/src/exclude.rs`(원본 `backup_executor.py`/`utils` 의 `PGDATA_EXCLUDE_LIST`, `EXCLUDE_LIST`, `get_tablespace_filters`, `fs.path_allowed`)
- Test: `crates/core/tests/tar.rs`

**Interfaces:**
- Produces:
  - `pub struct TarStream<W: Write>` — `fn new(w)`, `fn add_dir_tree(&mut self, src:&Path, arc_prefix:&str /* "" */, exclude:&[String], include:Option<&[String]>) -> io::Result<u64>`(원본 `upload_directory` 와 같은 순서: `os.walk` 순회 = 디렉터리 엔트리 먼저, 그 디렉터리의 파일, 하위 디렉터리; 루트 arcname `.`; 제외 디렉터리는 하위 전체 prune), `fn add_file(&mut self, src:&Path, arcname:&str)`, `fn add_bytes(&mut self, arcname:&str, data:&[u8], mode:u32, uid:u32, gid:u32)`, `fn finish(self) -> io::Result<W>`, `fn bytes_written(&self)->u64`. PAX 헤더, 심볼릭 링크는 링크 엔트리, 헤더 크기보다 짧게 읽히면 0 패딩, 열기 시 ENOENT 는 건너뜀.
  - `pub fn extract<R: Read>(r, dst:&Path) -> io::Result<()>`(PAX, 링크, 권한·mtime 복원, 경로 탈출 거부).

- [ ] **Step 1: Write the failing tests**
  - `excludes_match_python` — 임시 PGDATA 트리(`pg_wal/x`, `postmaster.pid`, `pg_replslot/a`, `base/1/123`, `pgsql_tmp...` 등)에 대해 Rust 가 넣은 arcname 집합 == 오라클 `CloudUploadController.upload_directory` 가 만든 tar 의 이름 집합(IT).
  - `tar_truncated_file_padded` — 크기 1 MiB 로 stat 후 읽기 전에 100 KiB 로 자른 파일(테스트 훅: `TarStream::add_file_with_size`), 결과 엔트리 크기 1 MiB, 뒷부분 0.
  - `tar_vanished_file_skipped` — 순회 중 삭제된 파일은 엔트리 없음, 에러 아님.
  - `python_tarfile_reads_rust_tar` (IT) — Python `tarfile.open(mode="r|")` 으로 전체 엔트리·내용 일치.
  - `extract_roundtrip` — Rust tar → `extract` → 원본 트리와 내용·모드 동일; `../evil` 엔트리 거부.
- [ ] **Step 2–4:** FAIL → 구현 → PASS.
- [ ] **Step 5: Commit** `feat(core): tar 쓰기·해제와 제외 규칙`

### Task 7: 카탈로그와 backup-list / backup-show

**Files:**
- Create: `crates/core/src/catalog.rs`(원본 `cloud.py::CloudBackupCatalog`: `get_backup_list`, `parse_backup_id`(ID, 이름, `latest`/`last`/`oldest`/`first`/`last-failed`), `get_backup_info`, `get_backup_files`, `get_wal_paths`, keep annotation 읽기 `annotations.py::KeepManagerMixinCloud`), `crates/cli/src/cmd/backup_list.rs`, `crates/cli/src/cmd/backup_show.rs`(원본 `clients/cloud_backup_list.py`, `cloud_backup_show.py`)
- Test: `crates/cli/tests/list_show_it.rs`

**Interfaces:**
- Consumes: `Store`, `BackupInfo`, `xlog::*`.
- Produces: `pub struct Catalog` — `async fn new(store, server) `, `backups() -> BTreeMap<String, BackupInfo>`, `resolve(id_or_name:&str) -> Result<String>`, `backup_files(&BackupInfo) -> BackupFiles { data: Vec<(String /*oid or "data"*/, Vec<String> /*keys in part order*/, Compression)> }`, `wal_paths() -> BTreeMap<String /*wal name*/, String /*key*/>`, `keep_target(id)->Option<String>`.
  - list `--format json` 출력: `{"backups_list": [to_show_json...]}` 시간순; console 형식도 원본과 같은 열.
  - show `--format json`: `{"cloud": to_show_json}`(원본이 서버 이름 키로 `cloud` 사용하는지 오라클로 확인, 다르면 오라클 값).

- [ ] **Step 1: Write the failing tests** (IT, MinIO 에 오라클 Python `barman-cloud-backup`… 대신, 오라클로 PG 17 에서 실제 백업 2개(gzip 1, zstd 1, 하나는 `--name nightly`) 생성)
  - `list_json_equals_python` — Rust `barman-cloud-backup-list --format json` 출력 JSON == Python 출력.
  - `show_by_name_and_latest_equals_python` — `nightly`, `latest`, 실제 ID 세 경우.
  - `show_missing_backup_exit_code_matches_python`.
- [ ] **Step 2–4:** FAIL → 구현 → PASS.
- [ ] **Step 5: Commit** `feat: backup-list, backup-show`

### Task 8: WAL archive / restore / check-wal-archive

**Files:**
- Create: `crates/core/src/wal.rs`, `crates/cli/src/cmd/{wal_archive,wal_restore,check_wal_archive}.rs` (원본 `clients/cloud_walarchive.py`, `cloud_walrestore.py`, `cloud_check_wal_archive.py`, `cloud.py::CloudWalDownloader`, `xlog.check_archive_usable`)
- Test: `crates/cli/tests/wal_it.rs`

**Interfaces:**
- Consumes: `Store::{put_if_absent, get_stream, head, list}`, `Compression`, `xlog::*`, `Catalog::wal_paths`.
- Produces: `wal-archive [opts] <dest> <server> <wal_path>` 키 `<prefix>/<server>/wals/<hash_dir>/<basename><suffix>`, `.history` 에는 `--history-tags`, 기존 객체가 있으면 원본 규칙대로 판정. `wal-restore [opts] <src> <server> <wal_name> <dest_path>` 확장자로 압축 판별, 원본과 같은 종료 코드. `check-wal-archive [--timeline N] <dest> <server>` 원본 판정.

- [ ] **Step 1: Write the failing tests**
  - `rust_archive_python_restore_bytes_equal` / `python_archive_rust_restore_bytes_equal` — `--zstd`, `--gzip`, 무압축 각각, 16 MiB WAL 과 `.history`.
  - `wal_archive_existing_same_ok`, `wal_archive_existing_diff_fails`(종료 코드 Python 과 동일).
  - `wal_restore_missing_exits_1`, `wal_restore_bad_name_exits_3`, `wal_restore_network_exits_2`(엔드포인트 닫힌 포트).
  - `check_wal_archive_matches_python` — 빈 버킷 0, WAL 있는 버킷 비 0, `--timeline` 더 큰 값이면 0.
- [ ] **Step 2–4:** FAIL → 구현 → PASS.
- [ ] **Step 5: Commit** `feat: WAL archive, restore, check`

### Task 9: barman-cloud-backup

**Files:**
- Create: `crates/core/src/pg.rs`(원본 `postgres.py` 쿼리: 서버 버전, `data_directory`, 설정 파일 경로, tablespaces, `xlog_segment_size`, systemid, `data_checksums`, `summarize_wal`, `current_size`, `start_concurrent_backup`, `stop_concurrent_backup`, `switch_wal`, `create_restore_point`, `is_in_recovery`, 최소 버전), `crates/core/src/upload.rs`(원본 `CloudUploadController`: 이름별 아카이브, 압축 후 크기 기준 분할 `_build_dest_name`, `statistics()` → copy_stats), `crates/core/src/backup.rs`(원본 `CloudBackup.coordinate_backup` + `ConcurrentBackupStrategy` + `CloudBackupUploader`), `crates/cli/src/cmd/backup.rs`(원본 `clients/cloud_backup.py` 인자; 스냅샷·Azure·GCS·`--max-bandwidth`·SSE·bz2/snappy/lz4 는 CLIErrorExit)
- Test: `crates/cli/tests/backup_it.rs`

**Interfaces:**
- Consumes: Task 1–6 전부.
- Produces: `pub async fn run_backup(cfg: BackupConfig) -> Result<String /*backup_id*/, BackupError>`; `BackupConfig { cloud: CloudArgs, conninfo: String, immediate_checkpoint: bool, jobs: usize, compression: Compression, name: Option<String>, max_archive_size: u64, min_chunk_size: Option<u64>, keepalive_interval: u64 }`. 연결 문자열 조립은 원본 `build_conninfo`/`quote_conninfo` 그대로. 파이프라인: 순회+tar(블로킹 스레드) → 압축(zstd MT) → `MultipartWriter`(async) 를 바운디드 채널로 연결.

- [ ] **Step 1: Write the failing tests** (IT, PG 17 컨테이너에 `pgbench -i -s 50` 데이터, tablespace 1개)
  - `rust_backup_python_restore_checksums_equal` — Rust `--zstd` 백업 → Python `barman-cloud-restore` 로 새 디렉터리에 복원 + Rust/Python 어느 쪽이든 wal-restore 로 `restore_command` 설정 → PG 기동 → 테이블별 `md5(string_agg(t::text, '' order by ...))` 원본과 동일.
  - `backup_info_done_and_python_show_ok` — status `DONE`, Python `barman-cloud-backup-show` 성공, `begin_wal/end_wal/timeline` 이 PG `pg_backup_*` 결과와 일치.
  - `backup_fails_marks_failed` — 업로드 도중 MinIO 정지(또는 PG 종료) → 종료 코드 비 0, `backup.info` status `FAILED`, error 가 `failure ` 로 시작.
  - `archive_split_naming` — `--max-archive-size 1MB` 로 `data.tar.zst`, `data_0001.tar.zst`… 생성, Python restore 성공.
  - `rejects_bzip2_flag` — `--bzip2` → 종료 3.
- [ ] **Step 2–4:** FAIL → 구현 → PASS.
- [ ] **Step 5: Commit** `feat: barman-cloud-backup`

### Task 10: barman-cloud-restore

**Files:**
- Create: `crates/core/src/restore.rs`, `crates/cli/src/cmd/restore.rs` (원본 `clients/cloud_restore.py`: `<src> <server> <backup_id> <recovery_dir>`, `--tablespace NAME:LOCATION`, 대상 디렉터리 존재·비어 있음 검사, 스냅샷 백업이면 에러)
- Test: `crates/cli/tests/restore_it.rs`

**Interfaces:**
- Consumes: `Catalog::{resolve, backup_files}`, `Store::get_stream`, `Compression::decoder`, `tar_read::extract`.
- Produces: 다운로드와 해제를 겹치는 스트리밍(조각 단위 read-ahead), tablespace 는 `pg_tblspc/<oid>` 링크와 대상 디렉터리 생성(원본과 동일 레이아웃), 분할 아카이브는 순서대로 이어서 해제.

- [ ] **Step 1: Write the failing tests**
  - `python_gzip_backup_rust_restore_checksums_equal` — 오라클 Python `--gzip` 백업 → Rust restore → PG 기동(+WAL) → 체크섬 동일. (Review Focus 1)
  - `python_zstd_backup_rust_restore` — 동일, zstd.
  - `rust_backup_rust_restore_with_tablespace_remap` — `--tablespace tbs:/new/path`.
  - `restore_into_nonempty_dir_fails` — 종료 코드 Python 과 동일.
- [ ] **Step 2–4:** FAIL → 구현 → PASS.
- [ ] **Step 5: Commit** `feat: barman-cloud-restore`

### Task 11: barman-cloud-backup-delete (보관정책)

**Files:**
- Create: `crates/core/src/retention.rs`(원본 `retention_policies.py`: `RECOVERY WINDOW OF N {DAYS|WEEKS|MONTHS}`, `REDUNDANCY N`, keep 대상 `full`/`standalone` 처리), `crates/cli/src/cmd/backup_delete.rs`(원본 `clients/cloud_backup_delete.py`: `-b/--backup-id`, `-r/--retention-policy`, `--dry-run`, `--minimum-redundancy`, `--batch-size`; 백업 삭제 후 더 이상 필요 없는 WAL 삭제 규칙 그대로)
- Test: `crates/cli/tests/delete_it.rs`

**Interfaces:**
- Consumes: `Catalog`, `Store::delete_many`, `xlog::*`.
- Produces: `pub fn plan_deletions(catalog_snapshot, policy, now) -> DeletionPlan { backups: Vec<String>, wals: Vec<String> }`(순수 함수, 시각 주입).

- [ ] **Step 1: Write the failing tests**
  - `dry_run_matches_python` — 같은 버킷(백업 5개, 다양한 시각은 `backup.info` 의 `end_time` 을 조작해 업로드, 하나는 keep annotation, 하나는 FAILED)에서 Rust `--dry-run` 과 Python `--dry-run` 이 지우겠다고 출력하는 백업·WAL 목록 동일. `RECOVERY WINDOW OF 7 DAYS`, `REDUNDANCY 2`.
  - `delete_by_id_then_python_list_consistent` — 실제 삭제 후 Python list 결과와 Rust list 결과 동일.
- [ ] **Step 2–4:** FAIL → 구현 → PASS.
- [ ] **Step 5: Commit** `feat: barman-cloud-backup-delete`

### Task 12: sidecar 이미지와 kind e2e

**Files:**
- Create: `Dockerfile`(stage 1: `golang` 로 `cloudnative-pg/plugin-barman-cloud` v0.16.0 의 `cmd/manager` 를 upstream `Dockerfile.sidecar` 와 같은 플래그로 빌드; stage 2: `rust` + musl 로 `barman-cloud` 정적 빌드; final: `gcr.io/distroless/static-debian12:nonroot` 에 `manager`, `barman-cloud`, 8개 심볼릭 링크를 upstream 이미지와 같은 PATH 위치에, 엔트리포인트·USER 는 upstream 과 동일), `tests/e2e/kind.sh`, `tests/e2e/manifests/*.yaml`
- Test: `tests/e2e/kind.sh` 자체

**Interfaces:**
- Consumes: 전체 바이너리.
- Produces: 이미지 태그 `barman-cloud-rs-sidecar:<git sha>`; e2e 스크립트 종료 0 = 통과.

- [ ] **Step 1:** upstream `containers/Dockerfile.sidecar` 의 final stage(USER, ENTRYPOINT, 바이너리 경로)를 확인해 같은 값으로 Dockerfile 작성. `docker build` 후 이미지 크기 출력(목표 < 50 MB), `docker run --entrypoint barman-cloud-backup <img> --help` 종료 0.
- [ ] **Step 2:** `tests/e2e/kind.sh` — kind 클러스터, cert-manager, CNPG 1.30.2, plugin-barman-cloud v0.16.0(`SIDECAR_IMAGE` 를 우리 이미지로), MinIO, `ObjectStore`(zstd, jobs 4) + Cluster(PG 17, 1 인스턴스) → pgbench 데이터 → 온디맨드 `Backup`(method plugin) `completed` 대기 → 데이터 추가 후 시각 기록 → WAL 스위치 → `bootstrap.recovery` 로 새 Cluster(PITR 시각 = 기록 시각) → 행 수가 기대값과 같은지 검사 → 보관정책 `1d` 동작(삭제 호출이 에러 없이 끝남) 확인.
- [ ] **Step 3:** 실행 `tests/e2e/kind.sh` → 종료 0.
- [ ] **Step 4: Commit** `feat: Rust 전용 sidecar 이미지와 kind e2e`

---

## 범위 밖 (이 계획 다음)

- Harbor 푸시, k8s 레포의 plugin-barman-cloud `SIDECAR_IMAGE` 변경, prod ObjectStore `compression: zstd` 전환, R2 실측 — e2e 통과 후 별도 결정(설계서 "검증 4").
