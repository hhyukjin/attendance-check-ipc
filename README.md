# 📋 출석 체크 프로그램 (Attendance Check Program)

> UNIX 시스템 프로그래밍 설계 과제  
> 동일한 출석 체크 기능을 **Named Pipe(FIFO)** 와 **Shared Memory** 두 가지 IPC 기법으로 각각 구현하고, 성능을 비교 분석한 프로젝트입니다.

## 목차

- [프로젝트 개요](#프로젝트-개요)
- [기능](#기능)
- [시스템 아키텍처](#시스템-아키텍처)
- [동기화 설계](#동기화-설계)
- [디렉토리 구조](#디렉토리-구조)
- [빌드 및 실행](#빌드-및-실행)
- [데모 시나리오](#데모-시나리오)
- [성능 비교](#성능-비교)
- [개발 환경](#개발-환경)

## 프로젝트 개요

다중 사용자 환경에서 클라이언트-서버 구조로 출석을 체크하고 기록을 관리하는 프로그램입니다.

- **프로세스 간 통신(IPC)**: Named Pipe(FIFO) / Shared Memory
- **멀티스레드 병행 처리**: 서버 4개, 클라이언트 3개의 스레드가 동작
- **동기화(Synchronization)**: Mutex, Condition Variable, Read-Write Lock을 활용하여 Race Condition 방지
- **다중 클라이언트 지원**: 2개 이상의 클라이언트가 동시에 접속 가능

## 기능

| 명령어 | 설명 |
|--------|------|
| `date` | 서버의 현재 시간을 조회 |
| `check` | 출석 체크 (사용자 이름 + 시간을 `record.txt`에 기록) |
| `record` | 해당 사용자의 출석 기록을 조회 |
| `exit` | 클라이언트 종료 |

## 시스템 아키텍처

### 스레드 구조

```
┌─────────────────────────────────────────────┐
│                Server Process               │
│                                             │
│  server_thread ──→ ┌──────────┐             │
│    (요청 수신)      │ Task Queue│             │
│                    └────┬─────┘             │
│          ┌──────────────┼──────────────┐    │
│          ▼              ▼              ▼    │
│    worker_thread  worker_thread  worker_thread
│      (작업 처리)    (작업 처리)    (작업 처리)  │
└─────────────────────────────────────────────┘

┌─────────────────────────────────────────────┐
│               Client Process                │
│                                             │
│  request_thread : 사용자 입력 → 서버에 전송    │
│  response_thread: 서버 응답 수신              │
│  ui_thread      : 터미널 화면 출력            │
└─────────────────────────────────────────────┘
```

### IPC 기법별 통신 방식

**Named Pipe (FIFO)**

```
Client A ──write──→ [fifo_server]  ──read──→ Server
Client B ──write──→ [fifo_server]  ──read──→ Server

Server ──write──→ [fifo_client_A] ──read──→ Client A
Server ──write──→ [fifo_client_B] ──read──→ Client B
```

- 모든 클라이언트 → 서버: 하나의 공유 FIFO (`fifo/fifo_server`)
- 서버 → 각 클라이언트: 클라이언트별 고유 FIFO (`fifo/fifo_client_{username}`)

**Shared Memory**

```
Client A ──┐                          ┌──→ Client A
Client B ──┴──→ [SHM_SERVER] ──→ Server
                 Server ──→ [SHM_CLIENT_A] ──→ Client A
                 Server ──→ [SHM_CLIENT_B] ──→ Client B
```

- 모든 클라이언트 → 서버: 하나의 공유 메모리 영역 (`SHM_KEY_SERVER = 60010`)
- 서버 → 각 클라이언트: 클라이언트별 고유 공유 메모리 (`SHM_KEY_CLIENT = 60011, 60012, ...`)

## 동기화 설계

| 공유 자원 | 동기화 도구 | 설명 |
|-----------|------------|------|
| Thread Pool 작업 큐 | `pthread_mutex` + `pthread_cond` | 작업 enqueue/dequeue 시 Race Condition 방지 |
| `record.txt` 파일 | `pthread_rwlock` | `check` → Write Lock, `record` → Read Lock |
| Shared Memory 영역 | `PTHREAD_PROCESS_SHARED` mutex + cond | 프로세스 간 공유 메모리 접근 동기화 |
| 클라이언트 `result[]` | `pthread_mutex` + `pthread_cond` | `response_thread`와 `ui_thread` 간 동기화 |

## 디렉토리 구조

```
.
├── Makefile
├── README.md
├── fifo_server.c      # Named Pipe 서버
├── fifo_client.c      # Named Pipe 클라이언트
├── shm_server.c       # Shared Memory 서버
├── shm_client.c       # Shared Memory 클라이언트 1 (key: 60011)
├── shm_client2.c      # Shared Memory 클라이언트 2 (key: 60012)
├── record.txt         # 출석 기록 파일
└── fifo/              # Named Pipe 파일이 생성되는 디렉토리
```

## 빌드 및 실행

### 빌드

```bash
make        # 전체 빌드
make clean  # 실행 파일 삭제
```

빌드 시 `fifo_server`, `fifo_client`, `shm_server`, `shm_client`, `shm_client2` 실행 파일이 생성됩니다.

### 실행 방법

**Named Pipe 버전**

```bash
# 터미널 1: 서버 실행
./fifo_server

# 터미널 2: 클라이언트 실행
./fifo_client <username>

# 터미널 3: 다른 클라이언트 실행
./fifo_client <username2>
```

**Shared Memory 버전**

```bash
# 터미널 1: 서버 실행
./shm_server

# 터미널 2: 클라이언트 1 실행
./shm_client <username>

# 터미널 3: 클라이언트 2 실행
./shm_client2 <username2>
```

### 종료 방법

- 클라이언트: `exit` 명령어 입력 또는 `Ctrl+C`
- 서버: `Ctrl+C`

> Shared Memory 버전은 종료 시 Signal Handler를 통해 공유 메모리를 자동으로 분리(`shmdt`) 및 제거(`shmctl`)합니다.

## 데모 시나리오

```
1. 서버 실행
   $ ./shm_server
   > server start

2. 클라이언트 접속
   $ ./shm_client kang
   > 명령어 입력 (date/check/record/exit):

3. 서버 시간 확인
   > date
   > 서버 응답: Server time: Wed Dec  4 23:47:57 2024

4. 출석 체크
   > check
   > 서버 응답: Check success
   >           kang:Wed Dec  4 23:49:39 2024

5. 출석 기록 조회
   > record
   > 서버 응답: kang:Wed Dec  4 23:49:39 2024
   >           kang:Wed Dec  4 23:47:57 2024

6. 종료
   > exit
```

## 성능 비교

클라이언트가 서버에 요청을 보내고 결과를 받기까지의 시간을 10회 측정한 평균입니다.

| IPC 기법 | 평균 응답 시간 |
|----------|--------------|
| Named Pipe (FIFO) | 0.000799초 |
| Shared Memory | 0.000403초 |

Shared Memory가 약 **50% 더 빠른** 성능을 보여줍니다. Named Pipe는 커널 버퍼를 경유하여 데이터를 전달하는 반면, Shared Memory는 사용자 공간에서 직접 데이터를 교환하기 때문입니다.

## 개발 환경

- **언어**: C
- **OS**: Linux Ubuntu
- **컴파일러**: GCC
- **라이브러리**: POSIX Threads (`-lpthread`)
