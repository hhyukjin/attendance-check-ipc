//
//  fifo_client.c
//  UnixSystem
//

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/shm.h>
#include <unistd.h>
#include <fcntl.h>
#include <pthread.h>
#include <errno.h>
#include <time.h>
#define BILLION 1000000000L
#define FPERM 0666
#define MAX_USERNAME 50
#define MAX_CLIENT_FIFO 100
#define BUFFER_SIZE 512
#define SHM_KEY_SERVER (key_t)60010
#define SHM_KEY_CLIENT (key_t)60011

// 요청 타입 열거형 (서버의 것과 동일하게 유지)
typedef enum {
    ENTRY_REQUEST,
    DATE_REQUEST,
    CHECK_REQUEST,
    RECORD_REQUEST,
    EXIT_REQUEST
} RequestType;

// 작업 구조체
typedef struct {
    key_t key;
    char username[MAX_USERNAME];
    RequestType type;
} Task;

// 서버 공유메모리 구조체
typedef struct {
    pthread_mutex_t shm_mutex;
    pthread_cond_t shm_cond;
    int is_vailed;
    Task task;
} ShmServer;

// 클라이언트 공유메모리 구조체
typedef struct {
    pthread_mutex_t shm_mutex;
    pthread_cond_t shm_cond;
    int is_vailed;
    char result[BUFFER_SIZE];
} ShmClient;

int exit_flag;
int shmid_server, shmid_client;
char username[MAX_USERNAME];
char result[BUFFER_SIZE];
ShmServer *shmaddr_server;
ShmClient *shmaddr_client;

pthread_mutex_t result_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t result_cond = PTHREAD_COND_INITIALIZER;
struct timespec start,stop;

// 요청 스레드: 사용자 입력 받아 서버에 요청
void* request_thread(void* arg) {
    
    char command[20];
    Task task;
    
    task.key = SHM_KEY_CLIENT;
    strcpy(task.username, username);    // 사용자 이름 설정

    while (!exit_flag) {
        scanf("%s", command);

        // 요청 타입 결정
        if (strcmp(command, "date") == 0) {
            task.type = DATE_REQUEST;
        } else if (strcmp(command, "check") == 0) {
            task.type = CHECK_REQUEST;
        } else if (strcmp(command, "record") == 0) {
            task.type = RECORD_REQUEST;
        } else if (strcmp(command, "exit") == 0) {
            task.type = EXIT_REQUEST;

            // 서버에 요청 전송
            pthread_mutex_lock(&shmaddr_server->shm_mutex);
            while (shmaddr_server->is_vailed == 1) {
                pthread_cond_wait(&shmaddr_server->shm_cond, &shmaddr_server->shm_mutex);
            }
            clock_gettime(CLOCK_MONOTONIC,&start);  //요청 시간
            shmaddr_server->task = task;
            shmaddr_server->is_vailed = 1;
            pthread_cond_signal(&shmaddr_server->shm_cond);
            pthread_mutex_unlock(&shmaddr_server->shm_mutex);

            exit_flag = 1;

            return NULL;

        } else {
            printf("\033[2J");      // 화면 지우기
            printf("\033[H");       // 커서를 화면 맨 위로 이동
            printf("잘못된 명령어입니다.\n");
            printf("\033[20;1H");   // 커서를 20번째 줄로 이동
            printf("명령어 입력 (date/check/record/exit): ");
            fflush(stdout);
            continue;
        }

        // 서버에 요청 전송
        pthread_mutex_lock(&shmaddr_server->shm_mutex);
        while (shmaddr_server->is_vailed == 1) {
            pthread_cond_wait(&shmaddr_server->shm_cond, &shmaddr_server->shm_mutex);
        }
        clock_gettime(CLOCK_MONOTONIC,&start);  //요청 시간
        shmaddr_server->task = task;
        shmaddr_server->is_vailed = 1;
        pthread_cond_signal(&shmaddr_server->shm_cond);
        pthread_mutex_unlock(&shmaddr_server->shm_mutex);
    }
    return NULL;
}

// 응답 스레드: 서버로부터 결과 수신
void* response_thread(void* arg) {

    while (!exit_flag) {
        pthread_mutex_lock(&shmaddr_client->shm_mutex);
        while (shmaddr_client->is_vailed == 0) {
            pthread_cond_wait(&shmaddr_client->shm_cond, &shmaddr_client->shm_mutex);
        }
        
        pthread_mutex_lock(&result_mutex);
        snprintf(result, sizeof(result), "%s", shmaddr_client->result);
        clock_gettime(CLOCK_MONOTONIC,&stop); //응답 시간
        pthread_cond_signal(&result_cond);
        pthread_mutex_unlock(&result_mutex);
        
        shmaddr_client->is_vailed = 0;
        
        pthread_cond_signal(&shmaddr_client->shm_cond);
        pthread_mutex_unlock(&shmaddr_client->shm_mutex);
    }

    return NULL;
}

void* ui_thread(void* arg) {
    printf("\033[2J");      // 화면 지우기
    printf("\033[H");       // 커서를 화면 맨 위로 이동
    printf("\033[20;1H");   // 커서를 20번째 줄로 이동
    printf("명령어 입력 (date/check/record/exit): ");
    fflush(stdout);
    
    while (1) {
        pthread_mutex_lock(&result_mutex);
        pthread_cond_wait(&result_cond,&result_mutex);
        printf("\033[2J");   // 화면 지우기
        printf("\033[H");    // 커서를 화면 맨 위로 이동
        printf("서버 응답\n%s\n", result);
        printf("\033[19;1H");
        printf("걸린 시간 : %.9f\n", (stop.tv_sec - start.tv_sec)+(double)(stop.tv_nsec - start.tv_nsec)/(double)BILLION);
        printf("\033[20;1H");
        printf("명령어 입력 (date/check/record/exit): ");
        fflush(stdout);
        pthread_mutex_unlock(&result_mutex);
        if (exit_flag) break;
    }
    return NULL;
}

pthread_mutexattr_t attr_mutex;
pthread_condattr_t attr_cond;

// 초기 설정
void shm_init(void) {
    
    // 뮤텍스와 조건변수를 여러 프로세스간 공유 가능하도록 attr 설정
    pthread_mutexattr_init(&attr_mutex);
    pthread_condattr_init(&attr_cond);
    
    pthread_mutexattr_setpshared(&attr_mutex, PTHREAD_PROCESS_SHARED);
    pthread_condattr_setpshared(&attr_cond, PTHREAD_PROCESS_SHARED);
    
    //서버 공유메모리 연결
    shmid_server = shmget(SHM_KEY_SERVER, 0, 0);
    if (shmid_server == -1) {
        perror("서버 공유메모리 연결 실패");
        exit(1);
    }
    shmaddr_server = (ShmServer*)shmat(shmid_server, 0, 0);
    
    //클라이언트 공유메모리 연결
    shmid_client = shmget(SHM_KEY_CLIENT,sizeof(ShmClient),IPC_CREAT|FPERM);
    shmaddr_client = (ShmClient*)shmat(shmid_client, NULL, 0);
    printf("%d\n", shmid_client);
    
    pthread_mutex_init(&shmaddr_client->shm_mutex, &attr_mutex);
    pthread_cond_init(&shmaddr_client->shm_cond, &attr_cond);
    
    // 서버에 entry 요청 전송
    Task task;
    
    task.key = SHM_KEY_CLIENT;
    strcpy(task.username, username);
    task.type = ENTRY_REQUEST;
    
    pthread_mutex_lock(&shmaddr_server->shm_mutex);
    while (shmaddr_server->is_vailed == 1) {
        pthread_cond_wait(&shmaddr_server->shm_cond, &shmaddr_server->shm_mutex);
    }
    shmaddr_server->task = task;
    shmaddr_server->is_vailed = 1;
    pthread_cond_signal(&shmaddr_server->shm_cond);
    pthread_mutex_unlock(&shmaddr_server->shm_mutex);
}

pthread_t request_tid, response_tid, ui_tid;

void sigint_handler(int sig) {
    printf("\n종료 중... 잠시만 기다려주세요.\n");

    // 요청 스레드 종료
    pthread_cancel(request_tid);

    // 서버에 종료 요청 전송
    Task task;
    
    task.key = SHM_KEY_CLIENT;
    strcpy(task.username, username); 
    task.type = EXIT_REQUEST;

    pthread_mutex_lock(&shmaddr_server->shm_mutex);
    while (shmaddr_server->is_vailed == 1) {
        pthread_cond_wait(&shmaddr_server->shm_cond, &shmaddr_server->shm_mutex);
    }
    shmaddr_server->task = task;
    shmaddr_server->is_vailed = 1;
    pthread_cond_signal(&shmaddr_server->shm_cond);
    pthread_mutex_unlock(&shmaddr_server->shm_mutex);

    exit_flag = 1;
}

int main(int argc, char* argv[]) {
    
    if (signal(SIGINT, sigint_handler) == SIG_ERR) {
        perror("signal 설정 오류");
        return 1;
    }

    // 사용자 이름 인자 확인
    if (argc != 2) {
        fprintf(stderr, "사용법: %s <username>\n", argv[0]);
        return 1;
    }

    // 사용자 이름과 FIFO 경로 설정
    strcpy(username, argv[1]);
    
    // 종료 flag 초기화
    exit_flag = 0;

    // 초기 설정
    shm_init();
    
    // 스레드 생성
    pthread_create(&request_tid, NULL, request_thread, NULL);
    pthread_create(&response_tid, NULL, response_thread, NULL);
    pthread_create(&ui_tid, NULL, ui_thread, NULL);

    // 스레드 종료 대기
    pthread_join(request_tid, NULL);
    pthread_join(response_tid, NULL);
    pthread_join(ui_tid, NULL);
    
    //리소스 해제
    pthread_mutex_destroy(&shmaddr_client->shm_mutex);
    pthread_cond_destroy(&shmaddr_client->shm_cond);
    pthread_mutex_destroy(&result_mutex);
    pthread_cond_destroy(&result_cond);
    pthread_mutexattr_destroy(&attr_mutex);
    pthread_condattr_destroy(&attr_cond);
    
    shmdt(shmaddr_server);
    shmdt(shmaddr_client);
    shmctl(shmid_client, IPC_RMID, NULL);

    printf("\n");

    return 0;
}
