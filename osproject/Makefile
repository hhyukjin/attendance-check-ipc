# 컴파일러 설정
CC = gcc
CFLAGS = -Wall -g
LDFLAGS = -lpthread

# 실행 파일 이름 및 소스 파일
TARGETS = fifo_server fifo_client shm_server shm_client shm_client2
SOURCES = fifo_server.c fifo_client.c shm_server.c shm_client.c shm_client2.c

# 기본 타겟: 모든 실행 파일 생성
all: $(TARGETS)

# 각 실행 파일에 대해 빌드 규칙
fifo_server: fifo_server.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

fifo_client: fifo_client.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

shm_server: shm_server.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

shm_client: shm_client.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

shm_client2: shm_client2.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

# clean 타겟: 생성된 실행 파일 삭제
clean:
	rm -f $(TARGETS)
