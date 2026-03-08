readme.txt

UNIX 시스템프로그래밍 설계과제

출석 체크 프로그램
설명 : client가 출석체크를 위해 서버의 현재 시간을 보고, 출석 체크하고, 출석 체크 기록 확인할 수 있는 프로그램이다.

make 하여 컴파일하면
fifo_server, fifo_client, shm_server, shm_client, shm_client2 이름의 실행파일이 생성된다.

파일이름 앞에 fifo_가 붙어 있는 실행파일은 named pipe를 이용해 구현한 프로그램이고,
파일이름 앞에 shm_가 붙어 있는 실행파일은 shared momory를 이용해 구현한 프로그램이다.

[프로그램 동작 방법]
터미널 창에서 "./{fifo/shm}_server"로 실행 파일을 실행한 뒤, 다른 터미널 창에서 "./{fifo/shm}_client" 로   client 실행 파일을  실행하면 된다.
client 실행 파일은 "{date/check/record/exit}" 명령어가 존재하고, 각 명령어를 입력하면 그에 맞는 결과가 출력된다.

[프로그램 종료 방법]
server 실행 파일은 "Ctrl+c"를 통해 강제로 종료하면 된다.
client 실행 파일은 "Ctrl+c" 혹은 exit 명령어를 입력하여 종료하면 된다.
