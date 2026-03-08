//
//  fifo_server.c
//  UnixSystem
//

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <pthread.h>
#define FPERM 0666
#define MAX_THREADS 3
#define MAX_QUEUE 100
#define MAX_USERNAME 50
#define MAX_CLIENT_FIFO 100
#define BUFFER_SIZE 512
#define FIFO_SERVER "fifo/fifo_server" // server named pipe
#define FIFO_CLIENT_TEMPLATE "fifo/fifo_client_%s" // client named pipe

// 작업 타입 열거형
typedef enum {
    DATE_REQUEST,
    CHECK_REQUEST,
    RECORD_REQUEST
} RequestType;

// 작업 구조체
typedef struct {
    char username[MAX_USERNAME];
    RequestType type;
} Task;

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
    char result[BUFFER_SIZE];
    char client_fifo[MAX_CLIENT_FIFO];
    int client_fd;
    
    time_t now = time(NULL);

    switch (task.type) {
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
    }

    // 클라이언트 FIFO에 결과 전송
    snprintf(client_fifo, sizeof(client_fifo), FIFO_CLIENT_TEMPLATE, task.username);
    client_fd = open(client_fifo, O_WRONLY);
    write(client_fd, result, strlen(result) + 1);
    close(client_fd);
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

// 서버 수신 스레드
void* server_thread(void* arg) {
    int server_fd;
    Task task;

    printf("server start\n");
    
    // making fifo
    if ((mkfifo (FIFO_SERVER, FPERM) == -1) && (errno != EEXIST)) {
        perror ("mkfifo");
        exit (1);
    }
    
    // opening fifo
    if((server_fd=open(FIFO_SERVER, O_RDONLY)) == -1){
        perror("fifo open fail");
        exit(1);
    }

    while (pool->running) {
        // 클라이언트로부터 요청 수신
        if (read(server_fd, &task, sizeof(Task)) > 0) {
            // 작업 큐에 추가
            enqueue_task(task);
            printf("%d Task from %s\n", task.type, task.username);
        }
    }

    close(server_fd);
    return NULL;
}

int main(int argc, char* argv[])
{

    pthread_t server_tid;
    
    // 스레드 풀 초기화
    thread_pool_init();
    
    // 서버 스레드 생성 (요청 수신)
    pthread_create(&server_tid, NULL, server_thread, NULL);
    
    // 메인 스레드에서 대기
    pthread_join(server_tid, NULL);
    
    // 스레드 정리
    pool->running = 0;
    for (int i = 0; i < MAX_THREADS; i++) {
        pthread_join(pool->threads[i], NULL);
    }
    
    // 리소스 해제
    pthread_mutex_destroy(&pool->queue_mutex);
    pthread_cond_destroy(&pool->queue_cond);
    pthread_rwlock_destroy(&record_file_rwlock);
    free(pool);
    
    return 0;
}
