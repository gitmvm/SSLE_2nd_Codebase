#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <ctype.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define MAX_ACCOUNTS 16
#define MAX_HISTORY 1024
#define BUF_SIZE 65536

typedef struct {
    char name[64];
    long balance;
} Account;

typedef struct {
    int active;
    char tx_id[128];
    char sender[64];
    char recipient[64];
    long amount;
} TxRecord;

typedef struct {
    pthread_mutex_t lock;
    char variant[64];
    char os_name[64];
    char lib_name[64];
    Account accounts[MAX_ACCOUNTS];
    int num_accounts;
    TxRecord history[MAX_HISTORY];
    int history_count;
} BankStore;

static BankStore g_bank;

static void json_escape(const char *src, char *dst, size_t dst_sz) {
    size_t j = 0;
    for (size_t i = 0; src[i] && j + 2 < dst_sz; i++) {
        unsigned char c = (unsigned char)src[i];
        if (c == '"' || c == '\\') {
            dst[j++] = '\\';
            dst[j++] = (char)c;
        } else if (c == '\n') {
            dst[j++] = '\\';
            dst[j++] = 'n';
        } else if (c == '\r') {
            dst[j++] = '\\';
            dst[j++] = 'r';
        } else {
            dst[j++] = (char)c;
        }
    }
    dst[j] = '\0';
}

static int find_account_idx(const char *name) {
    for (int i = 0; i < g_bank.num_accounts; i++) {
        if (strcmp(g_bank.accounts[i].name, name) == 0) {
            return i;
        }
    }
    return -1;
}

static int find_tx_idx(const char *tx_id) {
    for (int i = 0; i < g_bank.history_count; i++) {
        if (g_bank.history[i].active && strcmp(g_bank.history[i].tx_id, tx_id) == 0) {
            return i;
        }
    }
    return -1;
}

static void set_default_accounts_locked(void) {
    const char *names[4] = {"alice", "bob", "carol", "dave"};
    g_bank.num_accounts = 4;
    for (int i = 0; i < 4; i++) {
        snprintf(g_bank.accounts[i].name, sizeof(g_bank.accounts[i].name), "%s", names[i]);
        g_bank.accounts[i].balance = 100;
    }
    g_bank.history_count = 0;
}

static void format_balances_json_locked(char *out, size_t out_sz) {
    size_t pos = 0;
    pos += (size_t)snprintf(out + pos, out_sz - pos, "{");
    for (int i = 0; i < g_bank.num_accounts; i++) {
        char esc[128];
        json_escape(g_bank.accounts[i].name, esc, sizeof(esc));
        pos += (size_t)snprintf(
            out + pos,
            out_sz - pos,
            "%s\"%s\":%ld",
            i > 0 ? "," : "",
            esc,
            g_bank.accounts[i].balance
        );
    }
    snprintf(out + pos, out_sz - pos, "}");
}

static void format_history_json_locked(char *out, size_t out_sz) {
    size_t pos = 0;
    pos += (size_t)snprintf(out + pos, out_sz - pos, "[");
    int first = 1;
    for (int i = 0; i < g_bank.history_count; i++) {
        if (!g_bank.history[i].active) continue;
        char tid[256], snd[128], rcp[128], var[128];
        json_escape(g_bank.history[i].tx_id, tid, sizeof(tid));
        json_escape(g_bank.history[i].sender, snd, sizeof(snd));
        json_escape(g_bank.history[i].recipient, rcp, sizeof(rcp));
        json_escape(g_bank.variant, var, sizeof(var));
        pos += (size_t)snprintf(
            out + pos,
            out_sz - pos,
            "%s{\"ok\":true,\"duplicate\":false,\"tx_id\":\"%s\",\"sender\":\"%s\",\"recipient\":\"%s\",\"amount\":%ld,\"variant\":\"%s\"}",
            first ? "" : ",",
            tid,
            snd,
            rcp,
            g_bank.history[i].amount,
            var
        );
        first = 0;
    }
    snprintf(out + pos, out_sz - pos, "]");
}

static void build_snapshot_locked(char *out, size_t out_sz) {
    char bal[1024];
    char hist[49152];
    char var[128], osn[128], libn[128];
    format_balances_json_locked(bal, sizeof(bal));
    format_history_json_locked(hist, sizeof(hist));
    json_escape(g_bank.variant, var, sizeof(var));
    json_escape(g_bank.os_name, osn, sizeof(osn));
    json_escape(g_bank.lib_name, libn, sizeof(libn));
    snprintf(
        out,
        out_sz,
        "{\"ok\":true,\"variant\":\"%s\",\"os\":\"%s\",\"lib\":\"%s\",\"balances\":%s,\"applied_count\":%d,\"history\":%s}",
        var,
        osn,
        libn,
        bal,
        g_bank.history_count,
        hist
    );
}

static int json_get_string(const char *json, const char *key, char *out, size_t out_sz) {
    char pat[128];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(json, pat);
    if (!p) return 0;
    p += strlen(pat);
    while (*p && isspace((unsigned char)*p)) p++;
    if (*p != ':') return 0;
    p++;
    while (*p && isspace((unsigned char)*p)) p++;
    if (*p != '"') return 0;
    p++;
    size_t i = 0;
    while (*p && *p != '"' && i + 1 < out_sz) {
        if (*p == '\\' && p[1]) {
            p++;
        }
        out[i++] = *p++;
    }
    out[i] = '\0';
    return 1;
}

static int json_get_long(const char *json, const char *key, long *out_val) {
    char pat[128];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(json, pat);
    if (!p) return 0;
    p += strlen(pat);
    while (*p && isspace((unsigned char)*p)) p++;
    if (*p != ':') return 0;
    p++;
    while (*p && isspace((unsigned char)*p)) p++;
    char *endp = NULL;
    long val = strtol(p, &endp, 10);
    if (p == endp) return 0;
    *out_val = val;
    return 1;
}

static void parse_balances_from_json_locked(const char *body) {
    const char *p = strstr(body, "\"balances\"");
    if (!p) return;
    p = strchr(p, '{');
    if (!p) return;
    p++;
    while (*p && *p != '}') {
        while (*p && (*p == ',' || isspace((unsigned char)*p))) p++;
        if (*p == '}' || !*p) break;
        if (*p != '"') break;
        p++;
        char acct[64];
        size_t ai = 0;
        while (*p && *p != '"' && ai + 1 < sizeof(acct)) {
            acct[ai++] = *p++;
        }
        acct[ai] = '\0';
        if (*p == '"') p++;
        while (*p && *p != ':') p++;
        if (*p == ':') p++;
        while (*p && isspace((unsigned char)*p)) p++;
        char *endp = NULL;
        long val = strtol(p, &endp, 10);
        if (endp == p) break;
        int idx = find_account_idx(acct);
        if (idx < 0 && g_bank.num_accounts < MAX_ACCOUNTS) {
            idx = g_bank.num_accounts++;
            snprintf(g_bank.accounts[idx].name, sizeof(g_bank.accounts[idx].name), "%s", acct);
        }
        if (idx >= 0) {
            g_bank.accounts[idx].balance = val;
        }
        p = endp;
    }
}

static void parse_history_from_json_locked(const char *body) {
    const char *p = strstr(body, "\"history\"");
    if (!p) return;
    p = strchr(p, '[');
    if (!p) return;
    p++;
    g_bank.history_count = 0;
    while (*p && *p != ']') {
        while (*p && (*p == ',' || isspace((unsigned char)*p))) p++;
        if (*p == ']' || !*p) break;
        if (*p != '{') break;
        const char *obj_end = strchr(p, '}');
        if (!obj_end) break;
        size_t len = (size_t)(obj_end - p + 1);
        char item[1024];
        if (len >= sizeof(item)) len = sizeof(item) - 1;
        memcpy(item, p, len);
        item[len] = '\0';

        char tid[128] = "", snd[64] = "", rcp[64] = "";
        long amt = 0;
        json_get_string(item, "tx_id", tid, sizeof(tid));
        json_get_string(item, "sender", snd, sizeof(snd));
        json_get_string(item, "recipient", rcp, sizeof(rcp));
        json_get_long(item, "amount", &amt);
        if (tid[0] && g_bank.history_count < MAX_HISTORY) {
            TxRecord *rec = &g_bank.history[g_bank.history_count++];
            rec->active = 1;
            snprintf(rec->tx_id, sizeof(rec->tx_id), "%s", tid);
            snprintf(rec->sender, sizeof(rec->sender), "%s", snd);
            snprintf(rec->recipient, sizeof(rec->recipient), "%s", rcp);
            rec->amount = amt;
        }
        p = obj_end + 1;
    }
}

static const char *status_text(int code) {
    switch (code) {
        case 200: return "OK";
        case 400: return "Bad Request";
        case 404: return "Not Found";
        case 405: return "Method Not Allowed";
        case 409: return "Conflict";
        default: return "Internal Server Error";
    }
}

static void send_http_json(int fd, int code, const char *body) {
    size_t body_len = strlen(body);
    char header[512];
    int hlen = snprintf(
        header,
        sizeof(header),
        "HTTP/1.1 %d %s\r\nContent-Type: application/json\r\nContent-Length: %zu\r\nConnection: close\r\n\r\n",
        code,
        status_text(code),
        body_len
    );
    send(fd, header, (size_t)hlen, 0);
    send(fd, body, body_len, 0);
}

static void handle_client(int cfd) {
    char req[BUF_SIZE];
    size_t total = 0;
    while (total < sizeof(req) - 1) {
        ssize_t n = recv(cfd, req + total, sizeof(req) - 1 - total, 0);
        if (n <= 0) break;
        total += (size_t)n;
        req[total] = '\0';
        char *hdr_end = strstr(req, "\r\n\r\n");
        if (hdr_end) {
            long clen = 0;
            char *cl = strstr(req, "Content-Length:");
            if (!cl) cl = strstr(req, "content-length:");
            if (cl) {
                clen = strtol(cl + 15, NULL, 10);
            }
            size_t body_have = total - (size_t)((hdr_end + 4) - req);
            if (clen <= 0 || (long)body_have >= clen) {
                break;
            }
        }
    }
    if (total == 0) {
        close(cfd);
        return;
    }

    char method[16] = {0};
    char path[256] = {0};
    if (sscanf(req, "%15s %255s", method, path) != 2) {
        send_http_json(cfd, 400, "{\"ok\":false,\"error\":\"bad_request\"}");
        close(cfd);
        return;
    }

    const char *body = strstr(req, "\r\n\r\n");
    body = body ? body + 4 : "";

    char resp[BUF_SIZE];
    int code = 200;

    if (strcmp(method, "GET") == 0) {
        if (strcmp(path, "/health") == 0) {
            char var[128], osn[128], libn[128];
            pthread_mutex_lock(&g_bank.lock);
            json_escape(g_bank.variant, var, sizeof(var));
            json_escape(g_bank.os_name, osn, sizeof(osn));
            json_escape(g_bank.lib_name, libn, sizeof(libn));
            pthread_mutex_unlock(&g_bank.lock);
            snprintf(resp, sizeof(resp), "{\"ok\":true,\"variant\":\"%s\",\"os\":\"%s\",\"lib\":\"%s\"}", var, osn, libn);
            send_http_json(cfd, 200, resp);
        } else if (strcmp(path, "/balances") == 0) {
            char bal[1024];
            pthread_mutex_lock(&g_bank.lock);
            format_balances_json_locked(bal, sizeof(bal));
            pthread_mutex_unlock(&g_bank.lock);
            snprintf(resp, sizeof(resp), "{\"ok\":true,\"balances\":%s}", bal);
            send_http_json(cfd, 200, resp);
        } else if (strcmp(path, "/state") == 0) {
            pthread_mutex_lock(&g_bank.lock);
            build_snapshot_locked(resp, sizeof(resp));
            pthread_mutex_unlock(&g_bank.lock);
            send_http_json(cfd, 200, resp);
        } else {
            send_http_json(cfd, 404, "{\"ok\":false,\"error\":\"not_found\"}");
        }
    } else if (strcmp(method, "POST") == 0) {
        if (strcmp(path, "/reset") == 0) {
            pthread_mutex_lock(&g_bank.lock);
            set_default_accounts_locked();
            build_snapshot_locked(resp, sizeof(resp));
            pthread_mutex_unlock(&g_bank.lock);
            send_http_json(cfd, 200, resp);
        } else if (strcmp(path, "/sync_state") == 0) {
            pthread_mutex_lock(&g_bank.lock);
            parse_balances_from_json_locked(body);
            parse_history_from_json_locked(body);
            build_snapshot_locked(resp, sizeof(resp));
            pthread_mutex_unlock(&g_bank.lock);
            send_http_json(cfd, 200, resp);
        } else if (strcmp(path, "/transfer") == 0) {
            char tx_id[128] = "", sender[64] = "", recipient[64] = "";
            long amount = 0;
            json_get_string(body, "tx_id", tx_id, sizeof(tx_id));
            json_get_string(body, "sender", sender, sizeof(sender));
            json_get_string(body, "recipient", recipient, sizeof(recipient));
            json_get_long(body, "amount", &amount);

            pthread_mutex_lock(&g_bank.lock);
            int dup_idx = find_tx_idx(tx_id);
            if (dup_idx >= 0) {
                char bal[1024], tid[256], var[128];
                format_balances_json_locked(bal, sizeof(bal));
                json_escape(tx_id, tid, sizeof(tid));
                json_escape(g_bank.variant, var, sizeof(var));
                pthread_mutex_unlock(&g_bank.lock);
                snprintf(
                    resp,
                    sizeof(resp),
                    "{\"ok\":true,\"duplicate\":true,\"tx_id\":\"%s\",\"balances\":%s,\"variant\":\"%s\"}",
                    tid,
                    bal,
                    var
                );
                send_http_json(cfd, 200, resp);
            } else {
                int s_idx = find_account_idx(sender);
                int r_idx = find_account_idx(recipient);
                if (!tx_id[0] || s_idx < 0 || r_idx < 0 || strcmp(sender, recipient) == 0 || amount <= 0) {
                    pthread_mutex_unlock(&g_bank.lock);
                    send_http_json(cfd, 400, "{\"ok\":false,\"error\":\"invalid_transfer\"}");
                } else if (g_bank.accounts[s_idx].balance < amount) {
                    pthread_mutex_unlock(&g_bank.lock);
                    send_http_json(cfd, 409, "{\"ok\":false,\"error\":\"insufficient_funds\"}");
                } else {
                    g_bank.accounts[s_idx].balance -= amount;
                    g_bank.accounts[r_idx].balance += amount;
                    if (g_bank.history_count < MAX_HISTORY) {
                        TxRecord *rec = &g_bank.history[g_bank.history_count++];
                        rec->active = 1;
                        snprintf(rec->tx_id, sizeof(rec->tx_id), "%s", tx_id);
                        snprintf(rec->sender, sizeof(rec->sender), "%s", sender);
                        snprintf(rec->recipient, sizeof(rec->recipient), "%s", recipient);
                        rec->amount = amount;
                    }
                    char bal[1024], tid[256], var[128];
                    format_balances_json_locked(bal, sizeof(bal));
                    json_escape(tx_id, tid, sizeof(tid));
                    json_escape(g_bank.variant, var, sizeof(var));
                    pthread_mutex_unlock(&g_bank.lock);
                    snprintf(
                        resp,
                        sizeof(resp),
                        "{\"ok\":true,\"duplicate\":false,\"tx_id\":\"%s\",\"balances\":%s,\"variant\":\"%s\"}",
                        tid,
                        bal,
                        var
                    );
                    send_http_json(cfd, 200, resp);
                }
            }
        } else {
            send_http_json(cfd, 404, "{\"ok\":false,\"error\":\"not_found\"}");
        }
    } else {
        code = 405;
        send_http_json(cfd, code, "{\"ok\":false,\"error\":\"method_not_allowed\"}");
    }

    close(cfd);
}

int main(int argc, char **argv) {
    int port = 6002;
    snprintf(g_bank.variant, sizeof(g_bank.variant), "%s", "c-debian");
    snprintf(g_bank.os_name, sizeof(g_bank.os_name), "%s", "debian");
    snprintf(g_bank.lib_name, sizeof(g_bank.lib_name), "%s", "posix-sockets");

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
            port = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--variant") == 0 && i + 1 < argc) {
            snprintf(g_bank.variant, sizeof(g_bank.variant), "%s", argv[++i]);
        } else if (strcmp(argv[i], "--os") == 0 && i + 1 < argc) {
            snprintf(g_bank.os_name, sizeof(g_bank.os_name), "%s", argv[++i]);
        } else if (strcmp(argv[i], "--lib") == 0 && i + 1 < argc) {
            snprintf(g_bank.lib_name, sizeof(g_bank.lib_name), "%s", argv[++i]);
        }
    }

    pthread_mutex_init(&g_bank.lock, NULL);
    pthread_mutex_lock(&g_bank.lock);
    set_default_accounts_locked();
    pthread_mutex_unlock(&g_bank.lock);

    int sfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sfd < 0) {
        perror("socket");
        return 1;
    }
    int opt = 1;
    setsockopt(sfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((uint16_t)port);

    if (bind(sfd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(sfd);
        return 1;
    }
    if (listen(sfd, 64) < 0) {
        perror("listen");
        close(sfd);
        return 1;
    }

    for (;;) {
        int cfd = accept(sfd, NULL, NULL);
        if (cfd < 0) continue;
        handle_client(cfd);
    }
}
