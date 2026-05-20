/*
 * client.cpp - Клиентская часть клиент-серверного приложения
 * Бортник Иван Александрович, группа 3ИСИП-223
 * Системное программирование
 *
 * Консольный TCP-клиент с поддержкой обмена сообщениями,
 * файлами и обработки текстовых файлов на сервере.
 */

#define _CRT_SECURE_NO_WARNINGS
#define _WINSOCK_DEPRECATED_NO_WARNINGS

#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <direct.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <locale.h>
#include <io.h>

#pragma comment(lib, "ws2_32.lib")

#define BUF_SIZE 4096
#define SERVER_PORT 9090
#define CLIENT_FILES "client_files"
#define MAILSLOT_NAME "\\\\.\\mailslot\\chat_broadcast"

/* Глобальные переменные */
static SOCKET server_sock;
static volatile int running = 1;
static volatile int operation_lock = 0;
static int my_id = -1;

/* Прототипы функций */
DWORD WINAPI receiver_thread(LPVOID arg);
DWORD WINAPI mailslot_thread(LPVOID arg);
void show_help(void);
void do_upload(const char *filename);
void do_download(const char *filename);
void do_broadcast(const char *text);

/* ============================================================ */

int main(void) {
  WSADATA wsa;
  struct sockaddr_in server_addr;
  char server_ip[64];
  char input[BUF_SIZE];

  // Установка кодировки консоли
  SetConsoleOutputCP(65001);
  SetConsoleCP(65001);
#if defined(__MINGW32__) || defined(__MINGW64__)
  setvbuf(stdout, NULL, _IOFBF, 256);
  _setmode(_fileno(stdout), _O_BINARY);
  setlocale(LC_ALL, ".UTF-8");
#endif

  // Инициализация Winsock
  if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
    printf("[ОШИБКА] Не удалось инициализировать Winsock: %d\n",
           WSAGetLastError());
    return 1;
  }

  // Создание папки для скачанных файлов
  _mkdir(CLIENT_FILES);

  printf("========================================\n");
  printf("  Клиент для обмена данными в сети\n");
  printf("========================================\n\n");

  // Запрос IP-адреса сервера у пользователя
  printf("Введите IP-адрес сервера (или Enter для 127.0.0.1): ");
  fgets(server_ip, sizeof(server_ip), stdin);

  // Удаление переноса строки
  server_ip[strcspn(server_ip, "\r\n")] = '\0';

  // Если ничего не введено, используем localhost
  if (strlen(server_ip) == 0) {
    strcpy(server_ip, "127.0.0.1");
  }

  // Создание TCP-сокета
  server_sock = socket(AF_INET, SOCK_STREAM, 0);
  if (server_sock == INVALID_SOCKET) {
    printf("[ОШИБКА] Не удалось создать сокет: %d\n", WSAGetLastError());
    WSACleanup();
    return 1;
  }

  // Заполнение адреса сервера
  memset(&server_addr, 0, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(SERVER_PORT);
  server_addr.sin_addr.s_addr = inet_addr(server_ip);

  // Подключение к серверу
  printf("Подключаюсь к %s:%d...\n", server_ip, SERVER_PORT);
  if (connect(server_sock, (struct sockaddr *)&server_addr,
              sizeof(server_addr)) == SOCKET_ERROR) {
    printf("[ОШИБКА] Не удалось подключиться к серверу: %d\n",
           WSAGetLastError());
    closesocket(server_sock);
    WSACleanup();
    return 1;
  }

  printf("Подключение установлено!\n\n");

  // Запуск потока для приёма входящих сообщений от сервера
  HANDLE recv_thread = CreateThread(NULL, 0, receiver_thread, NULL, 0, NULL);
  if (!recv_thread) {
    printf("[ОШИБКА] Не удалось создать поток приёма (код: %lu).\n", GetLastError());
    closesocket(server_sock);
    WSACleanup();
    return 1;
  }

  HANDLE ms_thread = CreateThread(NULL, 0, mailslot_thread, NULL, 0, NULL);
  if (!ms_thread) {
    printf("[ОШИБКА] Не удалось запустить поток Mailslot (код: %lu).\n", GetLastError());
  } else {
    CloseHandle(ms_thread);
  }

  // Пауза для получения приветственного сообщения от сервера
  Sleep(300);

  // Вывод списка команд
  show_help();

  // Основной цикл обработки команд пользователя
  while (running) {
    printf("\n> ");
    if (!fgets(input, sizeof(input), stdin)) {
      break;
    }

    // Удаление переноса строки из ввода
    input[strcspn(input, "\r\n")] = '\0';

    // Пропуск пустых строк
    if (strlen(input) == 0)
      continue;

    // Обработка команды выхода
    if (strcmp(input, "exit") == 0) {
      send(server_sock, "exit", 4, 0);
      Sleep(200); // Пауза для получения ответа
      running = 0;
      break;
    }

    // Обработка справки локально
    if (strcmp(input, "/help") == 0) {
      show_help();
      continue;
    }

    // Обработка загрузки файла на сервер
    if (strncmp(input, "/upload ", 8) == 0) {
      do_upload(input + 8);
      continue;
    }

    // Обработка скачивания файла с сервера
    if (strncmp(input, "/download ", 10) == 0) {
      do_download(input + 10);
      continue;
    }

    if (strncmp(input, "/broadcast ", 11) == 0) {
      do_broadcast(input + 11);
      continue;
    }

    // Остальные команды отправляются напрямую серверу
    send(server_sock, input, (int)strlen(input), 0);

    // Небольшая пауза, чтобы поток приёма успел вывести ответ
    Sleep(200);
  }

  // Завершение работы
  printf("\nОтключение от сервера...\n");
  closesocket(server_sock);
  WaitForSingleObject(recv_thread, 1000);
  CloseHandle(recv_thread);
  WSACleanup();

  return 0;
}

/* Поток приёма - слушает сокет и выводит входящие сообщения */
DWORD WINAPI receiver_thread(LPVOID arg) {
  char buf[BUF_SIZE];

  while (running) {
    // Если идёт файловая операция, ждём её завершения
    if (operation_lock) {
      Sleep(50);
      continue;
    }

    // Используется select с таймаутом, чтобы не блокироваться навсегда
    fd_set fds;
    struct timeval tv;
    tv.tv_sec = 0;
    tv.tv_usec = 300000; // 300 мс

    FD_ZERO(&fds); // Очистка набора дескрипторов
    FD_SET(server_sock, &fds); // Добавление сокета сервера в набор

    int result = select(0, &fds, NULL, NULL, &tv);
    if (result > 0 && !operation_lock) {
      int n = recv(server_sock, buf, BUF_SIZE - 1, 0);
      if (n <= 0) {
        if (running) {
          printf("\n[!] Соединение с сервером потеряно.\n");
          running = 0;
        }
        break;
      }
      buf[n] = '\0';
      printf("%s", buf);

      if (my_id == -1) {
          char *p = strstr(buf, "Вы - клиент #");
          if (p) {
              char *hash = strchr(p, '#');
              if (hash) {
                  sscanf(hash + 1, "%d", &my_id);
              }
          }
      }
    }
  }

  return 0;
}

/* Вывод списка доступных команд */
void show_help(void) {
  printf("-------- Доступные команды --------\n");
  printf("  /msg <текст>              - Отправить сообщение\n");
  printf("  /upload <путь_к_файлу>    - Загрузить файл на сервер\n");
  printf("  /download <имя_файла>     - Скачать файл с сервера\n");
  printf(
      "  /process <файл> <кол-во>  - Заменить цифры на пробелы (вариант 3)\n");
  printf("  /history                  - Показать историю переписки\n");
  printf("  /broadcast <текст>        - Отправить всем клиентам\n");
  printf("  /list                     - Список файлов на сервере\n");
  printf("  /help                     - Показать эту справку\n");
  printf("  exit                      - Выйти\n");
  printf("-----------------------------------\n");
}

/* Загрузка файла с компьютера клиента на сервер */
void do_upload(const char *filename) {
  // Попытка открыть файл для чтения
  FILE *fp = fopen(filename, "rb");
  if (!fp) {
    printf("[!] Не удалось открыть файл: %s\n", filename);
    return;
  }

  // Определяю размер файла
  fseek(fp, 0, SEEK_END);
  long filesize = ftell(fp);
  fseek(fp, 0, SEEK_SET);

  if (filesize <= 0) {
    printf("[!] Файл пуст или недоступен.\n");
    fclose(fp);
    return;
  }

  // Извлечение только имени файла, без пути
  const char *basename = strrchr(filename, '\\');
  if (!basename)
    basename = strrchr(filename, '/');
  if (basename)
    basename++;
  else
    basename = filename;

  // Блокировка потока приёма на время файловой операции
  operation_lock = 1;
  Sleep(100);

  // Отправка серверу команды с именем файла и размером
  char cmd[512];
  sprintf(cmd, "/upload %s %ld", basename, filesize);
  send(server_sock, cmd, (int)strlen(cmd), 0);

  // Ожидание ответа сервера (READY или ошибка)
  char response[BUF_SIZE];
  int n = recv(server_sock, response, BUF_SIZE - 1, 0);
  if (n <= 0) {
    fclose(fp);
    operation_lock = 0;
    return;
  }
  response[n] = '\0';

  // Проверка готовности сервера принять файл
  if (strstr(response, "[READY]") == NULL) {
    printf("%s", response);
    fclose(fp);
    operation_lock = 0;
    return;
  }

  // Отправка содержимого файла порциями
  char buf[BUF_SIZE];
  long sent = 0;
  while (sent < filesize) {
    int chunk = (int)fread(buf, 1, BUF_SIZE, fp);
    if (chunk <= 0)
      break;
    send(server_sock, buf, chunk, 0);
    sent += chunk;
  }

  fclose(fp);

  // Получение подтверждения от сервера
  n = recv(server_sock, response, BUF_SIZE - 1, 0);
  if (n > 0) {
    response[n] = '\0';
    printf("%s", response);
  }

  // Снятие блокировки
  operation_lock = 0;
}

/* Скачивание файла с сервера на компьютер клиента */
void do_download(const char *filename) {
  // Блокировка потока приёма
  operation_lock = 1;
  Sleep(100);

  // Отправка запроса на скачивание
  char cmd[512];
  sprintf(cmd, "/download %s", filename);
  send(server_sock, cmd, (int)strlen(cmd), 0);

  // Получение ответа от сервера
  char response[BUF_SIZE];
  int n = recv(server_sock, response, BUF_SIZE - 1, 0);
  if (n <= 0) {
    operation_lock = 0;
    return;
  }
  response[n] = '\0';

  // Проверка заголовка файла от сервера
  if (strncmp(response, "[FILE]", 6) != 0) {
    printf("%s", response);
    operation_lock = 0;
    return;
  }

  // Разбор заголовка: [FILE] имя_файла размер
  char fname[256];
  long filesize;
  if (sscanf(response, "[FILE] %255s %ld", fname, &filesize) != 2) {
    printf("[!] Ошибка разбора заголовка файла.\n");
    operation_lock = 0;
    return;
  }

  // Подтверждение готовности к приёму
  send(server_sock, "OK", 2, 0);

  // Формирование пути для сохранения
  char filepath[512];
  sprintf(filepath, "%s/%s", CLIENT_FILES, fname);

  FILE *fp = fopen(filepath, "wb");
  if (!fp) {
    printf("[!] Не удалось создать файл: %s\n", filepath);
    // Вычитка данных, чтобы не нарушить протокол
    long remaining = filesize;
    char buf[BUF_SIZE];
    while (remaining > 0) {
      int to_read = remaining > BUF_SIZE ? BUF_SIZE : (int)remaining;
      int received = recv(server_sock, buf, to_read, 0);
      if (received <= 0)
        break;
      remaining -= received;
    }
    operation_lock = 0;
    return;
  }

  // Приём данных файла порциями и запись на диск
  long remaining = filesize;
  char buf[BUF_SIZE];
  while (remaining > 0) {
    int to_read = remaining > BUF_SIZE ? BUF_SIZE : (int)remaining;
    int received = recv(server_sock, buf, to_read, 0);
    if (received <= 0)
      break;
    fwrite(buf, 1, received, fp);
    remaining -= received;
  }

  fclose(fp);
  printf("[OK] Файл '%s' сохранён в %s (%ld байт)\n", fname, filepath,
         filesize);

  operation_lock = 0;
}

DWORD WINAPI mailslot_thread(LPVOID arg) {
    HANDLE hMailslot = CreateMailslotA(MAILSLOT_NAME, 0, MAILSLOT_WAIT_FOREVER, NULL);
    if (hMailslot == INVALID_HANDLE_VALUE) {
        printf("[ОШИБКА] Не удалось создать Mailslot (код: %lu).\n", GetLastError());
        return 1;
    }

    char buf[BUF_SIZE];
    DWORD bytesRead;

    while (running) {
        if (ReadFile(hMailslot, buf, sizeof(buf) - 1, &bytesRead, NULL)) {
            buf[bytesRead] = '\0';
            printf("\n%s\n", buf);
        }
    }

    CloseHandle(hMailslot);
    return 0;
}

void do_broadcast(const char *text) {
    if (my_id == -1) {
        printf("[!] Ошибка: ID клиента еще не получен от сервера.\n");
        return;
    }

    HANDLE hFile = CreateFileA(MAILSLOT_NAME, GENERIC_WRITE, FILE_SHARE_READ, NULL,
                               OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, NULL);
    if (hFile == INVALID_HANDLE_VALUE) {
        printf("[!] Не удалось отправить сообщение. Код ошибки: %lu\n", GetLastError());
        return;
    }

    char message[BUF_SIZE];
    sprintf(message, "[BROADCAST] Клиент #%d: %s", my_id, text);

    DWORD bytesWritten;
    if (!WriteFile(hFile, message, (DWORD)strlen(message), &bytesWritten, NULL)) {
        printf("[!] Ошибка записи в Mailslot. Код: %lu\n", GetLastError());
    } else {
        printf("[SYS] Сообщение отправлена через Mailslot (%lu байт).\n", bytesWritten);
    }

    CloseHandle(hFile);
}
