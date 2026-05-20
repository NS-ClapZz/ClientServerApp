/*
 * server.cpp - Серверная часть клиент-серверного приложения
 * Бортник Иван Александрович, группа 3ИСИП-223
 * Системное программирование
 *
 * Многопоточный TCP-сервер для обмена сообщениями и файлами
 * в локальной сети. Поддерживает работу с несколькими клиентами.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <direct.h>
#include <time.h>
#include <ctype.h>

#pragma comment(lib, "ws2_32.lib")

#define PORT 9090
#define BUF_SIZE 4096
#define MAX_CLIENTS 10
#define FILES_DIR "server_files"
#define LOG_FILE "chat_log.txt"

/* Структура для хранения данных о подключённом клиенте */
typedef struct {
    SOCKET sock;
    int id;
    int active;
    struct sockaddr_in addr;
} ClientInfo;

/* Глобальный массив клиентов и критическая секция для синхронизации */
static ClientInfo *clients[MAX_CLIENTS];
static int client_count = 0;
static CRITICAL_SECTION cs;

/* Прототипы функций */
DWORD WINAPI client_handler(LPVOID arg);
void add_client(ClientInfo *cl);
void remove_client(int id);
void send_to_client(SOCKET sock, const char *msg);
void send_to_all(const char *msg, int sender_id);
void log_message(const char *from, const char *text);
void handle_msg(ClientInfo *cl, char *args);
void handle_upload(ClientInfo *cl, char *args);
void handle_download(ClientInfo *cl, char *args);
void handle_process(ClientInfo *cl, char *args);
void handle_history(ClientInfo *cl);
void handle_broadcast(ClientInfo *cl, char *args);
void handle_list(ClientInfo *cl);
char *get_timestamp(void);

/* ============================================================ */

int main(void)
{
    WSADATA wsa;
    SOCKET server_sock;
    struct sockaddr_in server_addr, client_addr;
    int addr_len;

    // Установка кодировки консоли для корректного отображения русского текста
    SetConsoleOutputCP(65001);
    SetConsoleCP(65001);

    // Инициализация библиотеки Winsock
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        printf("[ОШИБКА] Не удалось инициализировать Winsock: %d\n", WSAGetLastError());
        return 1;
    }

    // Инициализация критической секции для потокобезопасного доступа
    InitializeCriticalSection(&cs);

    // Создание папки-репозитория для файлов, если её ещё нет
    _mkdir(FILES_DIR);

    // Создание TCP-сокета сервера
    server_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (server_sock == INVALID_SOCKET) {
        printf("[ОШИБКА] Не удалось создать сокет: %d\n", WSAGetLastError());
        WSACleanup();
        return 1;
    }

    // Разрешение повторного использования адреса (не ждать таймаут при перезапуске)
    int opt = 1;
    setsockopt(server_sock, SOL_SOCKET, SO_REUSEADDR, (const char *)&opt, sizeof(opt));

    // Заполнение структуры адреса сервера
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY; // Слушать на всех интерфейсах
    server_addr.sin_port = htons(PORT);

    // Привязка сокета к адресу и порту
    if (bind(server_sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) == SOCKET_ERROR) {
        printf("[ОШИБКА] Не удалось привязать сокет к порту %d: %d\n", PORT, WSAGetLastError());
        closesocket(server_sock);
        WSACleanup();
        return 1;
    }

    // Перевод сокета в режим прослушивания
    if (listen(server_sock, MAX_CLIENTS) == SOCKET_ERROR) {
        printf("[ОШИБКА] Ошибка при прослушивании: %d\n", WSAGetLastError());
        closesocket(server_sock);
        WSACleanup();
        return 1;
    }

    printf("========================================\n");
    printf("  Сервер запущен на порту %d\n", PORT);
    printf("  Ожидаю подключений...\n");
    printf("========================================\n\n");

    // Основной цикл - приём входящих подключений
    while (1) {
        addr_len = sizeof(client_addr);
        SOCKET new_sock = accept(server_sock, (struct sockaddr *)&client_addr, &addr_len);

        if (new_sock == INVALID_SOCKET) {
            printf("[ОШИБКА] Не удалось принять подключение: %d\n", WSAGetLastError());
            continue;
        }

        // Проверка: есть ли свободное место для нового клиента
        if (client_count >= MAX_CLIENTS) {
            printf("[!] Лимит клиентов достигнут, отклоняю подключение\n");
            send_to_client(new_sock, "[SYS] Сервер переполнен, попробуйте позже.\n");
            closesocket(new_sock);
            continue;
        }

        // Выделение памяти под структуру нового клиента
        ClientInfo *cl = (ClientInfo *)malloc(sizeof(ClientInfo));
        if (!cl) {
            closesocket(new_sock);
            continue;
        }
        cl->sock = new_sock;
        cl->addr = client_addr;
        cl->active = 1;

        // Регистрация клиента в общем списке
        add_client(cl);

        printf("[+] Клиент #%d подключился (%s:%d)\n",
               cl->id, inet_ntoa(client_addr.sin_addr), ntohs(client_addr.sin_port));

        // Отправка приветственного сообщения
        char welcome[256];
        sprintf(welcome, "[SYS] Добро пожаловать! Вы - клиент #%d. Введите /help для справки.\n", cl->id);
        send_to_client(cl->sock, welcome);

        // Создание отдельного потока для обслуживания этого клиента
        HANDLE thread = CreateThread(NULL, 0, client_handler, (LPVOID)cl, 0, NULL);
        if (thread) {
            CloseHandle(thread);
        }
    }

    closesocket(server_sock);
    DeleteCriticalSection(&cs);
    WSACleanup();
    return 0;
}

/* Получение строки с текущей датой и временем */
char *get_timestamp(void)
{
    static char buf[64];
    time_t now = time(NULL);
    struct tm *t = localtime(&now);
    strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", t);
    return buf;
}

/* Добавление клиента в глобальный массив */
void add_client(ClientInfo *cl)
{
    EnterCriticalSection(&cs);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i] == NULL) {
            cl->id = i;
            clients[i] = cl;
            client_count++;
            break;
        }
    }
    LeaveCriticalSection(&cs);
}

/* Удаление клиента из глобального массива */
void remove_client(int id)
{
    EnterCriticalSection(&cs);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i] && clients[i]->id == id) {
            clients[i] = NULL;
            client_count--;
            break;
        }
    }
    LeaveCriticalSection(&cs);
}

/* Отправка текстового сообщения клиенту */
void send_to_client(SOCKET sock, const char *msg)
{
    send(sock, msg, (int)strlen(msg), 0);
}

/* Рассылка сообщения всем подключённым клиентам, кроме отправителя */
void send_to_all(const char *msg, int sender_id)
{
    EnterCriticalSection(&cs);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i] && clients[i]->active && clients[i]->id != sender_id) {
            send_to_client(clients[i]->sock, msg);
        }
    }
    LeaveCriticalSection(&cs);
}

/* Запись сообщения в лог-файл переписки */
void log_message(const char *from, const char *text)
{
    EnterCriticalSection(&cs);
    FILE *fp = fopen(LOG_FILE, "a");
    if (fp) {
        fprintf(fp, "[%s] %s: %s\n", get_timestamp(), from, text);
        fclose(fp);
    }
    LeaveCriticalSection(&cs);
}

/* Обработка команды /msg – пересылка текстового сообщения */
void handle_msg(ClientInfo *cl, char *args)
{
    if (!args || strlen(args) == 0) {
        send_to_client(cl->sock, "[SYS] Использование: /msg <текст сообщения>\n");
        return;
    }

    char buf[BUF_SIZE];
    char from[32];
    sprintf(from, "Клиент #%d", cl->id);

    // Формирование сообщения и вывод на экран сервера
    sprintf(buf, "[MSG] %s: %s\n", from, args);
    printf("%s", buf);

    // Сохранение в файл переписки
    log_message(from, args);

    // Подтверждение отправителю
    send_to_client(cl->sock, "[SYS] Сообщение доставлено.\n");

    // Пересылка сообщения остальным клиентам
    send_to_all(buf, cl->id);
}

/* Обработка команды /upload – приём файла от клиента */
void handle_upload(ClientInfo *cl, char *args)
{
    char filename[256];
    long filesize;

    // Разбор параметров: имя файла и его размер в байтах
    if (!args || sscanf(args, "%255s %ld", filename, &filesize) != 2) {
        send_to_client(cl->sock, "[SYS] Использование: /upload <имя_файла> <размер>\n");
        return;
    }

    if (filesize <= 0 || filesize > 100 * 1024 * 1024) {
        send_to_client(cl->sock, "[SYS] Недопустимый размер файла.\n");
        return;
    }

    // Сигнал клиенту, что сервер готов принимать данные
    send_to_client(cl->sock, "[READY]\n");

    // Формирую полный путь для сохранения
    char filepath[512];
    sprintf(filepath, "%s/%s", FILES_DIR, filename);

    FILE *fp = fopen(filepath, "wb");
    if (!fp) {
        // Всё равно вычитываю данные, чтобы не нарушить протокол
        long remaining = filesize;
        char buf[BUF_SIZE];
        while (remaining > 0) {
            int to_read = remaining > BUF_SIZE ? BUF_SIZE : (int)remaining;
            int received = recv(cl->sock, buf, to_read, 0);
            if (received <= 0) return;
            remaining -= received;
        }
        send_to_client(cl->sock, "[SYS] Ошибка: не удалось сохранить файл на сервере.\n");
        return;
    }

    // Приём содержимого файла порциями
    long remaining = filesize;
    char buf[BUF_SIZE];
    while (remaining > 0) {
        int to_read = remaining > BUF_SIZE ? BUF_SIZE : (int)remaining;
        int received = recv(cl->sock, buf, to_read, 0);
        if (received <= 0) {
            fclose(fp);
            return;
        }
        fwrite(buf, 1, received, fp);
        remaining -= received;
    }

    fclose(fp);

    char response[512];
    sprintf(response, "[SYS] Файл '%s' (%ld байт) успешно загружен на сервер.\n", filename, filesize);
    send_to_client(cl->sock, response);
    printf("[ФАЙЛ] Клиент #%d загрузил: %s (%ld байт)\n", cl->id, filename, filesize);

    char log_text[512];
    sprintf(log_text, "Загрузил файл '%s' (%ld байт)", filename, filesize);
    char from[32];
    sprintf(from, "Клиент #%d", cl->id);
    log_message(from, log_text);
}

/* Обработка команды /download – отправка файла клиенту */
void handle_download(ClientInfo *cl, char *args)
{
    if (!args || strlen(args) == 0) {
        send_to_client(cl->sock, "[SYS] Использование: /download <имя_файла>\n");
        return;
    }

    // Удаление лишних пробелов и переносов строк из имени файла
    char filename[256];
    strncpy(filename, args, sizeof(filename) - 1);
    filename[sizeof(filename) - 1] = '\0';
    char *end = filename + strlen(filename) - 1;
    while (end > filename && (*end == ' ' || *end == '\n' || *end == '\r')) {
        *end = '\0';
        end--;
    }

    // Открытие запрошенного файла
    char filepath[512];
    sprintf(filepath, "%s/%s", FILES_DIR, filename);

    FILE *fp = fopen(filepath, "rb");
    if (!fp) {
        char response[512];
        sprintf(response, "[SYS] Ошибка: файл '%s' не найден на сервере.\n", filename);
        send_to_client(cl->sock, response);
        return;
    }

    // Определение размера файла
    fseek(fp, 0, SEEK_END);
    long filesize = ftell(fp);
    fseek(fp, 0, SEEK_SET);

    // Отправка заголовка с метаданными файла
    char header[512];
    sprintf(header, "[FILE] %s %ld\n", filename, filesize);
    send_to_client(cl->sock, header);

    // Ожидание подтверждения готовности от клиента
    char ack[64];
    int r = recv(cl->sock, ack, sizeof(ack) - 1, 0);
    if (r <= 0) {
        fclose(fp);
        return;
    }

    // Передача содержимого файла порциями
    char buf[BUF_SIZE];
    long sent_total = 0;
    while (sent_total < filesize) {
        int chunk = (int)fread(buf, 1, BUF_SIZE, fp);
        if (chunk <= 0) break;
        int sent = send(cl->sock, buf, chunk, 0);
        if (sent == SOCKET_ERROR) break;
        sent_total += sent;
    }

    fclose(fp);
    printf("[ФАЙЛ] Клиент #%d скачал: %s (%ld байт)\n", cl->id, filename, filesize);
}

/* Обработка команды /process - Вариант 3: замена цифр на пробелы */
void handle_process(ClientInfo *cl, char *args)
{
    char filename[256];
    int max_count;

    // Разбор параметров: имя файла и максимальное количество замен
    if (!args || sscanf(args, "%255s %d", filename, &max_count) != 2) {
        send_to_client(cl->sock, "[SYS] Использование: /process <имя_файла> <кол-во_замен>\n");
        return;
    }

    if (max_count <= 0) {
        send_to_client(cl->sock, "[SYS] Количество замен должно быть положительным числом.\n");
        return;
    }

    // Открытие файла в репозитории сервера
    char filepath[512];
    sprintf(filepath, "%s/%s", FILES_DIR, filename);

    FILE *fp = fopen(filepath, "r");
    if (!fp) {
        char response[512];
        sprintf(response, "[SYS] Ошибка открытия файла '%s': файл не найден.\n", filename);
        send_to_client(cl->sock, response);
        return;
    }

    // Чтение всего содержимого файла в буфер
    fseek(fp, 0, SEEK_END);
    long fsize = ftell(fp);
    fseek(fp, 0, SEEK_SET);

    char *content = (char *)malloc(fsize + 1);
    if (!content) {
        fclose(fp);
        send_to_client(cl->sock, "[SYS] Ошибка: не хватает памяти.\n");
        return;
    }

    fread(content, 1, fsize, fp);
    content[fsize] = '\0';
    fclose(fp);

    // Проход по содержимому и замена цифр на пробелы (не более max_count раз)
    int replaced = 0;
    for (long i = 0; i < fsize && replaced < max_count; i++) {
        if (isdigit((unsigned char)content[i])) {
            content[i] = ' ';
            replaced++;
        }
    }

    // Запись изменённого содержимого обратно в файл
    fp = fopen(filepath, "w");
    if (fp) {
        fwrite(content, 1, fsize, fp);
        fclose(fp);
    }

    free(content);

    // Отправка результата клиенту
    char response[512];
    sprintf(response,
            "[SYS] Файл '%s' обработан. Заменено цифр на пробелы: %d из запрошенных %d.\n",
            filename, replaced, max_count);
    send_to_client(cl->sock, response);
    printf("[ОБРАБОТКА] Клиент #%d: файл '%s', замен: %d/%d\n",
           cl->id, filename, replaced, max_count);

    // Запись операции в лог
    char log_text[512];
    sprintf(log_text, "Обработал файл '%s': %d замен цифр на пробелы", filename, replaced);
    char from[32];
    sprintf(from, "Клиент #%d", cl->id);
    log_message(from, log_text);
}

/* Обработка команды /history - отправка истории переписки */
void handle_history(ClientInfo *cl)
{
    FILE *fp = fopen(LOG_FILE, "r");
    if (!fp) {
        send_to_client(cl->sock, "[SYS] История переписки пуста.\n");
        return;
    }

    send_to_client(cl->sock, "[SYS] === История переписки ===\n");

    char line[BUF_SIZE];
    while (fgets(line, sizeof(line), fp)) {
        send_to_client(cl->sock, line);
        Sleep(10); // Небольшая пауза, чтобы сообщения не склеивались
    }

    send_to_client(cl->sock, "[SYS] === Конец истории ===\n");
    fclose(fp);
}

/* Обработка команды /broadcast - массовая рассылка всем клиентам */
void handle_broadcast(ClientInfo *cl, char *args)
{
    if (!args || strlen(args) == 0) {
        send_to_client(cl->sock, "[SYS] Использование: /broadcast <текст сообщения>\n");
        return;
    }

    char buf[BUF_SIZE];
    sprintf(buf, "[BROADCAST] Клиент #%d: %s\n", cl->id, args);

    // Рассылка всем подключённым клиентам, включая отправителя
    EnterCriticalSection(&cs);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i] && clients[i]->active) {
            send_to_client(clients[i]->sock, buf);
        }
    }
    LeaveCriticalSection(&cs);

    printf("[BROADCAST] Клиент #%d: %s\n", cl->id, args);

    // Фиксация в логе
    char from[32];
    sprintf(from, "Клиент #%d (broadcast)", cl->id);
    log_message(from, args);
}

/* Обработка команды /list - вывод списка файлов в репозитории */
void handle_list(ClientInfo *cl)
{
    WIN32_FIND_DATAA fd;
    char search_path[512];
    sprintf(search_path, "%s\\*", FILES_DIR);

    HANDLE hFind = FindFirstFileA(search_path, &fd);
    if (hFind == INVALID_HANDLE_VALUE) {
        send_to_client(cl->sock, "[SYS] Репозиторий файлов пуст.\n");
        return;
    }

    send_to_client(cl->sock, "[SYS] === Файлы на сервере ===\n");

    int count = 0;
    do {
        // Пропуск служебных записей каталога (. и ..)
        if (strcmp(fd.cFileName, ".") == 0 || strcmp(fd.cFileName, "..") == 0)
            continue;

        long size = (long)fd.nFileSizeLow;
        char line[512];
        sprintf(line, "  %s (%ld байт)\n", fd.cFileName, size);
        send_to_client(cl->sock, line);
        Sleep(10);
        count++;
    } while (FindNextFileA(hFind, &fd));

    FindClose(hFind);

    if (count == 0) {
        send_to_client(cl->sock, "  (пусто)\n");
    }

    char summary[128];
    sprintf(summary, "[SYS] Всего файлов: %d\n", count);
    send_to_client(cl->sock, summary);
}

/* Функция потока - обработка команд конкретного клиента */
DWORD WINAPI client_handler(LPVOID arg)
{
    ClientInfo *cl = (ClientInfo *)arg;
    char buf[BUF_SIZE];
    int bytes;

    while (1) {
        // Ожидание данных от клиента
        bytes = recv(cl->sock, buf, BUF_SIZE - 1, 0);
        if (bytes <= 0) {
            break; // Клиент отключился или произошла ошибка
        }
        buf[bytes] = '\0';

        // Удаление символов переноса строки в конце сообщения
        char *p = buf + strlen(buf) - 1;
        while (p >= buf && (*p == '\n' || *p == '\r')) {
            *p = '\0';
            p--;
        }

        // Обработка команды выхода
        if (strcmp(buf, "exit") == 0) {
            send_to_client(cl->sock, "[SYS] До свидания!\n");
            break;
        }

        // Определение команды и вызов соответствующего обработчика
        if (strncmp(buf, "/msg ", 5) == 0) {
            handle_msg(cl, buf + 5);
        }
        else if (strncmp(buf, "/upload ", 8) == 0) {
            handle_upload(cl, buf + 8);
        }
        else if (strncmp(buf, "/download ", 10) == 0) {
            handle_download(cl, buf + 10);
        }
        else if (strncmp(buf, "/process ", 9) == 0) {
            handle_process(cl, buf + 9);
        }
        else if (strcmp(buf, "/history") == 0) {
            handle_history(cl);
        }
        else if (strncmp(buf, "/broadcast ", 11) == 0) {
            handle_broadcast(cl, buf + 11);
        }
        else if (strcmp(buf, "/list") == 0) {
            handle_list(cl);
        }
        else {
            send_to_client(cl->sock, "[SYS] Неизвестная команда. Введите /help для справки.\n");
        }
    }

    // Клиент отключился - уведомление остальных и освобождение ресурсов
    printf("[-] Клиент #%d отключился\n", cl->id);

    char notify[128];
    sprintf(notify, "[SYS] Клиент #%d покинул чат.\n", cl->id);
    send_to_all(notify, cl->id);

    closesocket(cl->sock);
    remove_client(cl->id);
    free(cl);

    return 0;
}
