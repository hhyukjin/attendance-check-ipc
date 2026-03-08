//
//  fifo_server.c
//  UnixSystem
//

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/shm.h>
#include <sys/types.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <pthread.h>
#define FPERM 0666
#define MAX_THREADS 3
#define MAX_QUEUE 100
#define MAX_USERNAME 50
#define BUFFER_SIZE 512
#define SHM_KEY_SERVER (key_t)60010
#define SHM_KEY_CLIENT (key_t)60011
#define MAX_CLIENT 9

int exit_flag;

// 작업 타입 열거형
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

int shmid;
ShmServer *shmaddr_server;

// 클라이언트 공유메모리 구조체
typedef struct {
    pthread_mutex_t shm_mutex;
    pthread_cond_t shm_cond;
    int is_vailed;
    char result[BUFFER_SIZE];
} ShmClient;

// 클라이언트 공유메모리 주소
typedef struct {
    key_t key;
    int shmid;
    ShmClient* shmaddr_client;
} ShmClientInfo;

// 스레드 풀 구조체
typedef struct {
    Task queue[MAX_QUEUE];
    int front, rear, count;
    pthread_mutex_t queue_mutex;
    pthread_cond_t queue_cond;
    pthread_t threads[MAX_THREADS];
    int running;
} ThreadPool;

ThreadPool* pool;
ShmClientInfo client_list[MAX_CLIENT];

// 작업 큐에 작업 추가
void enqueue_task(Task task) {
    pthread_mutex_lock(&pool->queue_mutex);
    
    while (pool->count >= MAX_QUEUE) {
        pthread_cond_wait(&pool->queue_cond, &pool->queue_mutex);
    }
    
    pool->queue[pool->rear] = task;
    pool->rear = (pool->rear + 1) % MAX_QUEUE;
    pool->count++;
    
    pthread_cond_signal(&pool->queue_cond);
    pthread_mutex_unlock(&pool->queue_mutex);
}

// 작업 큐에서 작업 꺼내기
Task dequeue_task(void) {
    pthread_mutex_lock(&pool->queue_mutex);
    
    while (pool->count == 0) {
        pthread_cond_wait(&pool->queue_cond, &pool->queue_mutex);
    }
    
    Task task = pool->queue[pool->front];
    pool->front = (pool->front + 1) % MAX_QUEUE;
    pool->count--;
    
    pthread_cond_signal(&pool->queue_cond);
    pthread_mutex_unlock(&pool->queue_mutex);
    
    return task;
}

FILE *record_file;
pthread_rwlock_t record_file_rwlock = PTHREAD_RWLOCK_INITIALIZER;

// 작업 처리 함수
void process_task(Task task) {
    int i;
    char result[BUFFER_SIZE];
    for (i = 0; i < MAX_CLIENT; i++){
        if (client_list[i].key == task.key)
            break;
    }
    time_t now = time(NULL);

    switch (task.type) {
        case ENTRY_REQUEST:
            if ((client_list[i].shmid = shmget(task.key, 0, 0)) == -1){
                perror("client shmget");
                return;
            }
            client_list[i].shmaddr_client = (ShmClient*)shmat(client_list[i].shmid, 0, 0);
            snprintf(result, sizeof(result), "Connect");
            printf("%d (%s) connect\n", task.key, task.username);
            break;
            
        case DATE_REQUEST:
            snprintf(result, sizeof(result), "Server time: %s", ctime(&now));
            break;
        
        case CHECK_REQUEST: {
            pthread_rwlock_wrlock(&record_file_rwlock);
            if ((record_file = fopen("record.txt", "r+")) == NULL){
                record_file = fopen("record.txt", "w+");
            }
            // 파일 끝 위치 찾기
            fseek(record_file, 0, SEEK_END);
            long file_size = ftell(record_file);
            rewind(record_file);
            
            if (file_size > 0){
                char previous[file_size+1];
                fread(previous, sizeof(char), file_size, record_file);
                previous[file_size] = '\0';
                
                rewind(record_file);
                fprintf(record_file, "%s:%s", task.username, ctime(&now));
                fprintf(record_file, "%s", previous);
            } else {
                fprintf(record_file, "%s:%s", task.username, ctime(&now));
            }
            
            fclose(record_file);
            snprintf(result, sizeof(result), "Check sucess\n%s:%s", task.username, ctime(&now));
            
            pthread_rwlock_unlock(&record_file_rwlock);
            break;
        }
            
        case RECORD_REQUEST:
            // 특정 사용자의 기록만 읽기
            pthread_rwlock_rdlock(&record_file_rwlock);
            record_file = fopen("record.txt", "r");
            if (record_file == NULL) {
                snprintf(result, sizeof(result), "record file open fail");
            } else {
                // 결과를 저장할 임시 버퍼
                char temp_result[BUFFER_SIZE] = {0};
                char line[256];
                int found_records = 0;
                
                // 파일의 각 줄을 읽으면서 사용자 이름 확인
                while (fgets(line, sizeof(line), record_file)) {
                    // 줄에 요청한 사용자 이름이 포함되어 있는지 확인
                    if (strstr(line, task.username) != NULL) {
                        // 결과 버퍼에 줄 추가 (버퍼 오버플로우 방지)
                        if (strlen(temp_result) + strlen(line) < sizeof(temp_result)) {
                            strcat(temp_result, line);
                            found_records++;
                        }
                    }
                }
                
                // 결과 설정
                if (found_records > 0) {
                    snprintf(result, sizeof(result), "%s", temp_result);
                } else {
                    snprintf(result, sizeof(result), "No records found for %s", task.username);
                }
            }
            fclose(record_file);
            pthread_rwlock_unlock(&record_file_rwlock);
            break;
            
        case EXIT_REQUEST:

            snprintf(result, sizeof(result), "Disconnect");
            printf("%d (%s) disconnect\n", task.key, task.username);

            // 클라이언트 공유메모리에 결과 전송
            pthread_mutex_lock(&client_list[i].shmaddr_client->shm_mutex);
            while (client_list[i].shmaddr_client->is_vailed == 1) {
                pthread_cond_wait(&client_list[i].shmaddr_client->shm_cond, &client_list[i].shmaddr_client->shm_mutex);
            }
            snprintf(client_list[i].shmaddr_client->result, sizeof(client_list[i].shmaddr_client->result), "%s", result);
            client_list[i].shmaddr_client->is_vailed = 1;
            pthread_cond_signal(&client_list[i].shmaddr_client->shm_cond);
            pthread_mutex_unlock(&client_list[i].shmaddr_client->shm_mutex);
            // 전송 후 메모리 해제
            shmdt(client_list[i].shmaddr_client);
            return;
    }

    // 클라이언트 공유메모리에 결과 전송
    pthread_mutex_lock(&client_list[i].shmaddr_client->shm_mutex);
    while (client_list[i].shmaddr_client->is_vailed == 1) {
        pthread_cond_wait(&client_list[i].shmaddr_client->shm_cond, &client_list[i].shmaddr_client->shm_mutex);
    }
    snprintf(client_list[i].shmaddr_client->result, sizeof(client_list[i].shmaddr_client->result), "%s", result);
    client_list[i].shmaddr_client->is_vailed = 1;
    pthread_cond_signal(&client_list[i].shmaddr_client->shm_cond);
    pthread_mutex_unlock(&client_list[i].shmaddr_client->shm_mutex);
}

// 워커 스레드 함수
void* worker_thread(void* arg) {
    while (pool->running) {
        Task task = dequeue_task();
        process_task(task);
    }
    return NULL;
}

// 스레드 풀 초기화
void thread_pool_init(void) {
    pool = malloc(sizeof(ThreadPool));
    pool->front = 0;
    pool->rear = 0;
    pool->count = 0;
    pool->running = 1;

    pthread_mutex_init(&pool->queue_mutex, NULL);
    pthread_cond_init(&pool->queue_cond, NULL);

    // 워커 스레드 생성
    for (int i = 0; i < MAX_THREADS; i++) {
        pthread_create(&pool->threads[i], NULL, worker_thread, NULL);
    }
}

pthread_mutexattr_t attr_mutex;
pthread_condattr_t attr_cond;

// 공유메모리 초기화
void shm_init(void) {
    
    // 뮤텍스와 조건변수를 여러 프로세스간 공유 가능하도록 attr 설정
    pthread_mutexattr_init(&attr_mutex);
    pthread_condattr_init(&attr_cond);
    
    pthread_mutexattr_setpshared(&attr_mutex, PTHREAD_PROCESS_SHARED);
    pthread_condattr_setpshared(&attr_cond, PTHREAD_PROCESS_SHARED);
    
    // 서버 공유메모리 초기화
    shmid = shmget(SHM_KEY_SERVER,sizeof(ShmServer),IPC_CREAT|FPERM); // 서버 공유메모리 생성 및 접근
    printf("%d\n", shmid);
    shmaddr_server = (ShmServer*)shmat(shmid, NULL, 0);
    
    pthread_mutex_init(&shmaddr_server->shm_mutex, &attr_mutex);
    pthread_cond_init(&shmaddr_server->shm_cond, &attr_cond);
    
    // 클라이언트 공유메모리 key값 초기화
    for (int i = 0; i < MAX_CLIENT; i++) {
        client_list[i].key = SHM_KEY_CLIENT+i;
    }
}

// 서버 수신 스레드
void* server_thread(void* arg) {
    Task task;

    printf("server start\n");

    while (pool->running) {
        // 클라이언트로부터 요청 수신
        pthread_mutex_lock(&shmaddr_server->shm_mutex);
        while (shmaddr_server->is_vailed == 0) {
            pthread_cond_wait(&shmaddr_server->shm_cond, &shmaddr_server->shm_mutex);
        }
        task = shmaddr_server->task;
        shmaddr_server->is_vailed = 0;
        pthread_cond_signal(&shmaddr_server->shm_cond);
        pthread_mutex_unlock(&shmaddr_server->shm_mutex);
        
        enqueue_task(task);
        printf("%d Task from %s\n", task.type, task.username);
    }

    return NULL;
}

pthread_t server_tid;

void sigint_handler(int sig) {
    printf("\n서버 종료 중... 잠시만 기다려주세요.\n");
    exit_flag = 1;
    pthread_cancel(server_tid);
}

int main(int argc, char* argv[])
{

    if (signal(SIGINT, sigint_handler) == SIG_ERR) {
        perror("signal 설정 오류");
        return 1;
    }
    
    exit_flag = 0;
    
    // 공유메모리 초기화
    shm_init();
    
    // 스레드 풀 초기화
    thread_pool_init();
    
    // 서버 스레드 생성 (요청 수신)
    pthread_create(&server_tid, NULL, server_thread, NULL);
    
    // 메인 스레드에서 대기
    pthread_join(server_tid, NULL);
    
    if (exit_flag) {
        // 스레드 정리
        pool->running = 0;
        for (int i = 0; i < MAX_THREADS; i++) {
            pthread_cancel(pool->threads[i]);
        }
        
        // 리소스 해제
        pthread_mutex_destroy(&pool->queue_mutex);
        pthread_cond_destroy(&pool->queue_cond);
        pthread_rwlock_destroy(&record_file_rwlock);
        pthread_mutexattr_destroy(&attr_mutex);
        pthread_condattr_destroy(&attr_cond);
        pthread_mutex_destroy(&shmaddr_server->shm_mutex);
        pthread_cond_destroy(&shmaddr_server->shm_cond);

        free(pool);
        shmdt(shmaddr_server);
        shmctl(shmid, IPC_RMID, NULL);
        
        printf("서버 종료 완료.\n");
    }
    
    return 0;
}
