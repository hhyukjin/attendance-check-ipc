//
//  fifo_client.c
//  UnixSystem
//

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <sys/stat.h>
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
#define FIFO_SERVER "fifo/fifo_server" // server named pipe
#define FIFO_CLIENT_TEMPLATE "fifo/fifo_client_%s" // client named pipe

// 요청 타입 열거형 (서버의 것과 동일하게 유지)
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

char username[MAX_USERNAME];
char client_fifo[MAX_CLIENT_FIFO];
char result[BUFFER_SIZE];
pthread_mutex_t result_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t result_cond = PTHREAD_COND_INITIALIZER;
struct timespec start,stop;

// 요청 스레드: 사용자 입력 받아 서버에 요청
void* request_thread(void* arg) {
    int server_fd;
    char command[20];
    Task task;

    server_fd = open(FIFO_SERVER, O_WRONLY);
    if (server_fd == -1) {
        perror("서버 FIFO 열기 실패");
        return NULL;
    }

    while (1) {
        scanf("%s", command);

        // 요청 타입 결정
        if (strcmp(command, "date") == 0) {
            task.type = DATE_REQUEST;
        } else if (strcmp(command, "check") == 0) {
            task.type = CHECK_REQUEST;
        } else if (strcmp(command, "record") == 0) {
            task.type = RECORD_REQUEST;
        } else if (strcmp(command, "exit") == 0) {
            printf("프로그램 종료\n");
            kill(getpid(), SIGTERM);
        } else {
            printf("\033[2J");      // 화면 지우기
            printf("\033[H");       // 커서를 화면 맨 위로 이동
            printf("잘못된 명령어입니다.\n");
            printf("\033[20;1H");   // 커서를 20번째 줄로 이동
            printf("명령어 입력 (date/check/record/exit): ");
            fflush(stdout);
            continue;
        }

        // 사용자 이름 설정
        strcpy(task.username, username);

        // 서버에 요청 전송
        clock_gettime(CLOCK_MONOTONIC,&start);
        write(server_fd, &task, sizeof(Task));
    }

    close(server_fd);
    return NULL;
}

// 응답 스레드: 서버로부터 결과 수신
void* response_thread(void* arg) {
    int client_fd;
    long bytes_read;

    // 클라이언트 FIFO 생성
    if ((mkfifo (client_fifo, FPERM) == -1) && (errno != EEXIST)) {
        perror ("mkfifo");
        exit (1);
    }

    if((client_fd = open(client_fifo, O_RDONLY)) == -1){
        perror("fifo open fail");
        exit(1);
    }

    while (1) {
        pthread_mutex_lock(&result_mutex);
        // 서버 응답 읽기
        if ((bytes_read = read(client_fd, result, sizeof(result))) == -1 ){
            perror ("fifo read fail");
        }
        if (bytes_read > 0) {
            result[bytes_read] = '\0';  // 문자열 종료 보장
            clock_gettime(CLOCK_MONOTONIC,&stop);
            pthread_cond_signal(&result_cond);
        }
        pthread_mutex_unlock(&result_mutex);
    }

    close(client_fd);
    return NULL;
}

//void clear_screen(void) {
//    printf("\033[2J");   // 화면 지우기
//    printf("\033[H");    // 커서를 화면 맨 위로 이동
//}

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
    }
}

int main(int argc, char* argv[]) {
    pthread_t request_tid, response_tid, ui_tid;

    // 사용자 이름 인자 확인
    if (argc != 2) {
        fprintf(stderr, "사용법: %s <username>\n", argv[0]);
        return 1;
    }

    // 사용자 이름과 FIFO 경로 설정
    strcpy(username, argv[1]);
    snprintf(client_fifo, sizeof(client_fifo), FIFO_CLIENT_TEMPLATE, username);

    // 스레드 생성
    pthread_create(&request_tid, NULL, request_thread, NULL);
    pthread_create(&response_tid, NULL, response_thread, NULL);
    pthread_create(&ui_tid, NULL, ui_thread, NULL);

    // 스레드 종료 대기
    pthread_join(request_tid, NULL);
    pthread_join(response_tid, NULL);
    pthread_join(ui_tid, NULL);

    return 0;
}
