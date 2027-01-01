/* SPDX-License-Identifier: GPL-3.0-only
 *
 * fnsync-nautilus.c — Native Nautilus 4 (GNOME Files 43–50+) integration for FNSync.
 *
 * Connects to the running FNSync desktop Unix socket (v1 NDJSON IPC) with zero
 * python3-nautilus dependency. Provides:
 *   - NautilusInfoProvider: status emblems (fnsync-*) + list view status attribute
 *   - NautilusColumnProvider: "FNSync Status" list view column
 *   - NautilusMenuProvider: branded "FNSync" submenu with status summary, icons,
 *     on-demand actions (download/pin/unpin/free space), and Open FNSync action
 *   - NautilusPropertiesModelProvider: native Libadwaita Properties section
 *
 * A download shows a ring that fills with the bytes that arrived, and a file
 * whose content is being read from the NAS shows a turning ring until the
 * reads settle.
 */

#define _GNU_SOURCE
#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

#include <gio/gio.h>
#include <glib.h>

#ifdef USE_MINI_NAUTILUS_HEADER
# include "nautilus-ext4-mini.h"
#else
# include <nautilus-extension.h>
#endif

#include "places.h"

/* Provider forward declaration: the grouping helpers below use it. */
typedef struct _FNSyncProvider FNSyncProvider;

typedef struct {
    gint     refcount;
    gint     stop_flag;
    GWeakRef provider;
} SubContext;

#define DISCONNECT_GRACE_US   (10 * G_USEC_PER_SEC)
#define PARTIAL_MISS_GRACE_US (3  * G_USEC_PER_SEC)
#define BATCH_NOTIFY_THRESHOLD 5
/* While something is downloading or loading, the loading ring moves one frame
 * per tick and the active paths are asked for their state every second tick. */
#define ACTIVITY_TICK_MS       150
#define ACTIVITY_REFRESH_EVERY 2
/* Rings are shipped for every two percent and every loading frame. */
#define PROGRESS_STEP          2
#define LOADING_FRAMES         8
#ifndef SUBSCRIBER_POLL_MS
#define SUBSCRIBER_POLL_MS     500
#endif

/* -------------------------------------------------------------------------- */
/* Localization (zh / en / ja)                                                */
/* -------------------------------------------------------------------------- */
typedef enum { LANG_ZH = 0, LANG_EN = 1, LANG_JA = 2 } Lang;

static Lang
current_lang(void)
{
    const char *const *names = g_get_language_names();
    if (!names)
        return LANG_EN;
    for (int i = 0; names[i]; i++) {
        if (g_str_has_prefix(names[i], "zh"))
            return LANG_ZH;
        if (g_str_has_prefix(names[i], "ja"))
            return LANG_JA;
        if (g_str_has_prefix(names[i], "en") || strcmp(names[i], "C") == 0)
            return LANG_EN;
    }
    return LANG_EN;
}

static const char *
tr3(const char *zh, const char *en, const char *ja)
{
    switch (current_lang()) {
    case LANG_ZH: return zh;
    case LANG_JA: return ja;
    default:      return en;
    }
}

static const char *
state_label(const char *state)
{
    if (!state || !state[0]) return "";
    if (strcmp(state, "online") == 0)       return tr3("仅云端", "Cloud Only", "クラウドのみ");
    if (strcmp(state, "cached") == 0)       return tr3("已缓存本地", "Cached Locally", "ローカルキャッシュ");
    if (strcmp(state, "pinned") == 0)       return tr3("已固定本地", "Pinned Locally", "ローカル固定");
    if (strcmp(state, "transferring") == 0) return tr3("正在传输", "Syncing", "同期中");
    if (strcmp(state, "loading") == 0)     return tr3("正在加载", "Loading", "読み込み中");
    if (strcmp(state, "dirty") == 0)        return tr3("待上传", "Pending Upload", "アップロード待ち");
    if (strcmp(state, "waiting") == 0)      return tr3("等待同步", "Queued", "同期待ち");
    if (strcmp(state, "conflict") == 0)     return tr3("同步冲突", "Conflict", "競合");
    return state;
}

static gboolean
is_valid_emblem_state(const char *state)
{
    if (!state) return FALSE;
    return strcmp(state, "online") == 0 || strcmp(state, "cached") == 0 ||
           strcmp(state, "pinned") == 0 || strcmp(state, "waiting") == 0 ||
           strcmp(state, "transferring") == 0 || strcmp(state, "dirty") == 0 ||
           strcmp(state, "conflict") == 0 || strcmp(state, "loading") == 0;
}

static gchar *
format_bytes(guint64 size)
{
    static const char *units[] = { "B", "KB", "MB", "GB", "TB" };
    double val = (double)size;
    size_t idx = 0;
    while (val >= 1024.0 && idx < G_N_ELEMENTS(units) - 1) {
        val /= 1024.0;
        idx++;
    }
    if (idx == 0)
        return g_strdup_printf("%" G_GUINT64_FORMAT " B", size);
    return g_strdup_printf("%.1f %s", val, units[idx]);
}

/* -------------------------------------------------------------------------- */
/* Minimal JSON helpers (escape & flat/array-of-object parser)                */
/* -------------------------------------------------------------------------- */
static void
json_append_escaped(GString *out, const char *s)
{
    g_string_append_c(out, '"');
    for (const unsigned char *p = (const unsigned char *)s; p && *p; p++) {
        switch (*p) {
        case '"':  g_string_append(out, "\\\""); break;
        case '\\': g_string_append(out, "\\\\"); break;
        case '\b': g_string_append(out, "\\b");  break;
        case '\f': g_string_append(out, "\\f");  break;
        case '\n': g_string_append(out, "\\n");  break;
        case '\r': g_string_append(out, "\\r");  break;
        case '\t': g_string_append(out, "\\t");  break;
        default:
            if (*p < 0x20)
                g_string_append_printf(out, "\\u%04x", (unsigned)*p);
            else
                g_string_append_c(out, (char)*p);
            break;
        }
    }
    g_string_append_c(out, '"');
}

static const char *
skip_ws(const char *p)
{
    while (p && (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n'))
        p++;
    return p;
}

static const char *
parse_json_string(const char *p, gchar **out)
{
    if (!p || *p != '"')
        return NULL;
    p++;
    GString *buf = out ? g_string_new(NULL) : NULL;
    while (*p && *p != '"') {
        if (*p == '\\' && p[1]) {
            p++;
            char c = *p;
            if (c == 'u' && p[1] && p[2] && p[3] && p[4]) {
                char hex[5] = { p[1], p[2], p[3], p[4], '\0' };
                gunichar cp = (gunichar)strtoul(hex, NULL, 16);
                if (buf)
                    g_string_append_unichar(buf, cp);
                p += 4;
            } else {
                char decoded = c;
                if (c == 'n') decoded = '\n';
                else if (c == 'r') decoded = '\r';
                else if (c == 't') decoded = '\t';
                else if (c == 'b') decoded = '\b';
                else if (c == 'f') decoded = '\f';
                if (buf)
                    g_string_append_c(buf, decoded);
            }
            p++;
        } else {
            if (buf)
                g_string_append_c(buf, *p);
            p++;
        }
    }
    if (*p != '"') {
        if (buf) g_string_free(buf, TRUE);
        return NULL;
    }
    if (out)
        *out = g_string_free(buf, FALSE);
    return p + 1;
}

static const char *
skip_json_value(const char *p)
{
    p = skip_ws(p);
    if (!p || !*p) return NULL;
    if (*p == '"')
        return parse_json_string(p, NULL);
    if (*p == '{' || *p == '[') {
        char open = *p, close = (*p == '{') ? '}' : ']';
        int depth = 0;
        while (*p) {
            if (*p == '"') {
                p = parse_json_string(p, NULL);
                if (!p) return NULL;
                continue;
            }
            if (*p == open) depth++;
            else if (*p == close && --depth == 0) return p + 1;
            p++;
        }
        return NULL;
    }
    while (*p && *p != ',' && *p != '}' && *p != ']' && *p != ' ' && *p != '\t' && *p != '\r' && *p != '\n')
        p++;
    return p;
}

/* Iterate key/value pairs inside a JSON object starting at '{'. */
typedef void (*JsonFieldCb)(const char *key, const char *val_start, gpointer user_data);

static const char *
parse_json_object(const char *p, JsonFieldCb cb, gpointer user_data)
{
    p = skip_ws(p);
    if (!p || *p != '{') return NULL;
    p = skip_ws(p + 1);
    if (*p == '}') return p + 1;
    while (*p) {
        gchar *key = NULL;
        p = parse_json_string(skip_ws(p), &key);
        if (!p) return NULL;
        p = skip_ws(p);
        if (*p != ':') {
            g_free(key);
            return NULL;
        }
        p = skip_ws(p + 1);
        if (cb) cb(key, p, user_data);
        g_free(key);
        p = skip_json_value(p);
        if (!p) return NULL;
        p = skip_ws(p);
        if (*p == ',') {
            p = skip_ws(p + 1);
            continue;
        }
        if (*p == '}') return p + 1;
        return NULL;
    }
    return NULL;
}

/* -------------------------------------------------------------------------- */
/* Socket IPC v1                                                              */
/* -------------------------------------------------------------------------- */
static gchar *
fnsync_resolve_path(const char *raw)
{
    if (!raw || raw[0] != '/')
        return NULL;
    char resolved[PATH_MAX];
    if (realpath(raw, resolved))
        return g_strdup(resolved);
    gchar *parent = g_path_get_dirname(raw);
    gchar *base = g_path_get_basename(raw);
    gchar *out = NULL;
    if (parent && strcmp(parent, raw) != 0 && realpath(parent, resolved))
        out = g_build_filename(resolved, base, NULL);
    else
        out = g_strdup(raw);
    g_free(parent);
    g_free(base);
    return out;
}

static gchar *
fnsync_config_key(void)
{
    const char *cfg_home = g_getenv("XDG_CONFIG_HOME");
    gchar *cfg_raw = (cfg_home && cfg_home[0])
        ? g_build_filename(cfg_home, "fn-sync-client", NULL)
        : g_build_filename(g_get_home_dir(), ".config", "fn-sync-client", NULL);

    gchar *canonical = fnsync_resolve_path(cfg_raw);
    g_free(cfg_raw);
    if (!canonical)
        return NULL;
    gchar *digest = g_compute_checksum_for_string(G_CHECKSUM_SHA256, canonical, -1);
    g_free(canonical);
    if (!digest)
        return NULL;

    gchar *key = g_strndup(digest, 16);
    g_free(digest);
    return key;
}

static gchar *
fnsync_places_hub_dir(void)
{
    gchar *key = fnsync_config_key();
    if (!key)
        return NULL;
    const char *data_env = g_getenv("XDG_DATA_HOME");
    gchar *data_raw = (data_env && data_env[0] == '/')
        ? g_strdup(data_env)
        : g_build_filename(g_get_home_dir(), ".local", "share", NULL);
    gchar *data_dir = fnsync_resolve_path(data_raw);
    g_free(data_raw);
    if (!data_dir) {
        g_free(key);
        return NULL;
    }
    gchar *places_name = g_strdup_printf("places-%s", key);
    gchar *hub = g_build_filename(data_dir, "fnsync", places_name, NULL);
    g_free(places_name);
    g_free(data_dir);
    g_free(key);
    return hub;
}

static gchar *
fnsync_socket_path(void)
{
    gchar *key = fnsync_config_key();
    if (!key)
        return NULL;

    const char *runtime = g_getenv("XDG_RUNTIME_DIR");
    gchar *runtime_owned = NULL;
    if (!runtime || !runtime[0]) {
        runtime_owned = g_strdup_printf("/run/user/%u", (unsigned)geteuid());
        runtime = runtime_owned;
    }
    gchar *name = g_strdup_printf("fnsync-%s.sock", key);
    gchar *path = g_build_filename(runtime, name, NULL);
    g_free(key);
    g_free(name);
    g_free(runtime_owned);
    return path;
}

static int
ipc_connect(int timeout_sec)
{
    gchar *path = fnsync_socket_path();
    if (!path)
        return -1;
    if (strlen(path) >= sizeof(((struct sockaddr_un *)0)->sun_path)) {
        g_free(path);
        return -1;
    }
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        g_free(path);
        return -1;
    }
    struct timeval tv = { .tv_sec = timeout_sec, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    g_strlcpy(addr.sun_path, path, sizeof(addr.sun_path));
    g_free(path);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    struct ucred cred;
    socklen_t len = sizeof(cred);
    if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &len) != 0 || cred.uid != geteuid()) {
        close(fd);
        return -1;
    }
    return fd;
}

static gboolean
ipc_write_all(int fd, const char *data, size_t len)
{
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, data + sent, len - sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;
            return FALSE;
        }
        sent += (size_t)n;
    }
    return TRUE;
}

typedef enum {
    IPC_READ_OK = 0,
    IPC_READ_TIMEOUT,
    IPC_READ_EOF,
    IPC_READ_ERROR,
} IpcReadStatus;

/* Read one newline-terminated line with explicit timeout/EOF status so callers
 * never inspect stale errno after a zero-byte EOF recv(). */
static IpcReadStatus
ipc_read_line_timed(int fd, size_t max_len, int timeout_ms, gchar **line_out)
{
    if (line_out)
        *line_out = NULL;
    GString *buf = g_string_sized_new(256);
    char ch;
    while (buf->len < max_len) {
        struct pollfd pfd = { .fd = fd, .events = POLLIN, .revents = 0 };
        int ready = poll(&pfd, 1, timeout_ms);
        if (ready < 0) {
            if (errno == EINTR) continue;
            g_string_free(buf, TRUE);
            return IPC_READ_ERROR;
        }
        if (ready == 0) {
            gboolean empty = (buf->len == 0);
            g_string_free(buf, TRUE);
            return empty ? IPC_READ_TIMEOUT : IPC_READ_ERROR;
        }
        ssize_t n = recv(fd, &ch, 1, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            if ((errno == EAGAIN || errno == EWOULDBLOCK) && buf->len == 0) {
                g_string_free(buf, TRUE);
                return IPC_READ_TIMEOUT;
            }
            g_string_free(buf, TRUE);
            return IPC_READ_ERROR;
        }
        if (n == 0) {
            g_string_free(buf, TRUE);
            return IPC_READ_EOF;
        }
        g_string_append_c(buf, ch);
        if (ch == '\n') {
            if (line_out)
                *line_out = g_string_free(buf, FALSE);
            else
                g_string_free(buf, TRUE);
            return IPC_READ_OK;
        }
    }
    g_string_free(buf, TRUE);
    return IPC_READ_ERROR;
}

static gchar *
ipc_read_line(int fd, size_t max_len)
{
    gchar *line = NULL;
    return ipc_read_line_timed(fd, max_len, 2000, &line) == IPC_READ_OK ? line : NULL;
}

static gchar *
ipc_request_raw(const char *json_line)
{
    int fd = ipc_connect(2);
    if (fd < 0)
        return NULL;
    gboolean ok = ipc_write_all(fd, json_line, strlen(json_line));
    gchar *reply = ok ? ipc_read_line(fd, 1024 * 1024) : NULL;
    close(fd);
    return reply;
}

/* -------------------------------------------------------------------------- */
/* Entry model & JSON decoders                                                */
/* -------------------------------------------------------------------------- */
typedef struct {
    gchar     *uri;
    gchar     *state;
    gchar     *phase;     /* active download stage; NULL for older or idle clients */
    gboolean   directory;
    gboolean   pinned;
    gboolean   delete_allowed;
    guint64    size;
    gboolean   has_size;
    gint       progress;  /* share of a download that arrived, -1 when unknown */
    guint      frame;     /* loading ring frame, kept here and not from the client */
    gchar     *root;
    gchar     *rel_path;
} EntryState;

static void
entry_state_free(gpointer p)
{
    EntryState *e = p;
    if (!e) return;
    g_free(e->uri);
    g_free(e->state);
    g_free(e->phase);
    g_free(e->root);
    g_free(e->rel_path);
    g_free(e);
}

static EntryState *
entry_state_copy(const EntryState *src)
{
    if (!src) return NULL;
    EntryState *e = g_new0(EntryState, 1);
    e->uri = g_strdup(src->uri);
    e->state = g_strdup(src->state);
    e->phase = g_strdup(src->phase);
    e->directory = src->directory;
    e->pinned = src->pinned;
    e->size = src->size;
    e->has_size = src->has_size;
    e->progress = src->progress;
    e->root = g_strdup(src->root);
    e->rel_path = g_strdup(src->rel_path);
    e->delete_allowed = src->delete_allowed;
    return e;
}

static gint entry_download_percent(const EntryState *e);

static gboolean
entry_state_equal(const EntryState *a, const EntryState *b)
{
    if (a == b) return TRUE;
    if (!a || !b) return FALSE;
    return g_strcmp0(a->state, b->state) == 0 &&
           g_strcmp0(a->phase, b->phase) == 0 &&
           a->directory == b->directory &&
           a->pinned == b->pinned &&
           a->delete_allowed == b->delete_allowed &&
           a->size == b->size &&
           a->has_size == b->has_size &&
           entry_download_percent(a) == entry_download_percent(b) &&
           g_strcmp0(a->root, b->root) == 0 &&
           g_strcmp0(a->rel_path, b->rel_path) == 0;
}

static const char *
entry_phase_label(const EntryState *e)
{
    if (!e || !e->phase) return NULL;
    if (strcmp(e->phase, "preparing") == 0)  return tr3("准备传输", "Preparing", "準備中");
    if (strcmp(e->phase, "downloading") == 0) return tr3("正在下载", "Downloading", "ダウンロード中");
    if (strcmp(e->phase, "uploading") == 0) return tr3("正在上传", "Uploading", "アップロード中");
    if (strcmp(e->phase, "verifying") == 0)  return tr3("正在校验", "Verifying", "検証中");
    if (strcmp(e->phase, "saving") == 0)     return tr3("正在保存", "Saving", "保存中");
    return NULL;
}

static gboolean
entry_is_loading(const EntryState *e)
{
    return (entry_phase_label(e) && ((g_strcmp0(e->phase, "downloading") != 0 && g_strcmp0(e->phase, "uploading") != 0) || e->progress < 0)) ||
           (!entry_phase_label(e) && g_strcmp0(e->state, "loading") == 0);
}

static gboolean
entry_is_active(const EntryState *e)
{
    return entry_phase_label(e) || g_strcmp0(e->state, "loading") == 0 ||
           g_strcmp0(e->state, "transferring") == 0;
}

static gint
entry_download_percent(const EntryState *e)
{
    if (!e) return -1;
    if (g_strcmp0(e->phase, "downloading") == 0 || g_strcmp0(e->phase, "uploading") == 0 ||
        (!entry_phase_label(e) && g_strcmp0(e->state, "transferring") == 0))
        return e->progress;
    return -1;
}

static gchar *
entry_status_text(const EntryState *e)
{
    const char *text = entry_phase_label(e);
    if (!text) text = state_label(e ? e->state : NULL);
    gint progress = entry_download_percent(e);
    return progress >= 0 ? g_strdup_printf("%s %d%%", text, progress) : g_strdup(text);
}

/* The emblem for a state: a ring at the download's progress, the current
 * loading frame, or the plain state icon. */
static void
emblem_for_state(const EntryState *e, gchar *buf, size_t size)
{
    gint progress = entry_download_percent(e);
    if (entry_is_loading(e)) {
        g_snprintf(buf, size, "fnsync-loading-%u", e->frame % LOADING_FRAMES);
    } else if (progress >= 0) {
        g_snprintf(buf, size, "fnsync-progress-%d", progress / PROGRESS_STEP * PROGRESS_STEP);
    } else {
        g_snprintf(buf, size, "fnsync-%s", e->state);
    }
}

static void
parse_status_item_field(const char *key, const char *val, gpointer ud)
{
    EntryState *e = ud;
    if (strcmp(key, "uri") == 0) {
        g_clear_pointer(&e->uri, g_free);
        parse_json_string(val, &e->uri);
    } else if (strcmp(key, "state") == 0) {
        g_clear_pointer(&e->state, g_free);
        if (*val == '"') parse_json_string(val, &e->state);
    } else if (strcmp(key, "phase") == 0) {
        g_clear_pointer(&e->phase, g_free);
        if (*val == '"') parse_json_string(val, &e->phase);
    } else if (strcmp(key, "directory") == 0) {
        e->directory = g_str_has_prefix(val, "true");
    } else if (strcmp(key, "delete_allowed") == 0) {
        e->delete_allowed = g_str_has_prefix(val, "true");
    } else if (strcmp(key, "pinned") == 0) {
        e->pinned = g_str_has_prefix(val, "true");
    } else if (strcmp(key, "size") == 0 && g_ascii_isdigit(*val)) {
        e->size = g_ascii_strtoull(val, NULL, 10);
        e->has_size = TRUE;
    } else if (strcmp(key, "progress") == 0 && g_ascii_isdigit(*val)) {
        e->progress = (gint)MIN(g_ascii_strtoull(val, NULL, 10), 100);
    } else if (strcmp(key, "root") == 0 && *val == '"') {
        g_clear_pointer(&e->root, g_free);
        parse_json_string(val, &e->root);
    } else if (strcmp(key, "rel_path") == 0 && *val == '"') {
        g_clear_pointer(&e->rel_path, g_free);
        parse_json_string(val, &e->rel_path);
    }
}

typedef struct {
    gboolean   ok;
    gchar     *revision;
    gchar     *error;
    guint64    op_id;
    gboolean   done;
    guint64    placeholders, local_files, blocked, dirs;
    gchar     *message;
    guint64    succeeded;
    guint64    skipped;
    guint64    failed;
    gchar     *reason;
    GPtrArray *items; /* EntryState* */
} RpcReply;

static void
rpc_reply_clear(RpcReply *r)
{
    g_clear_pointer(&r->message, g_free);
    g_clear_pointer(&r->revision, g_free);
    g_clear_pointer(&r->error, g_free);
    g_clear_pointer(&r->reason, g_free);
    g_clear_pointer(&r->items, g_ptr_array_unref);
}

static void
parse_op_item_field(const char *key, const char *val, gpointer ud)
{
    gchar **reason_out = ud;
    if (strcmp(key, "reason") == 0 && *val == '"' && !*reason_out) {
        parse_json_string(val, reason_out);
    }
}

static void
parse_reply_field(const char *key, const char *val, gpointer ud)
{
    RpcReply *r = ud;
    if (strcmp(key, "ok") == 0) {
        r->ok = g_str_has_prefix(val, "true");
    } else if (strcmp(key, "message") == 0 && *val == '"') {
        parse_json_string(val, &r->message);
    } else if (strcmp(key, "placeholders") == 0) {
        r->placeholders = g_ascii_strtoull(val, NULL, 10);
    } else if (strcmp(key, "local_files") == 0) {
        r->local_files = g_ascii_strtoull(val, NULL, 10);
    } else if (strcmp(key, "blocked") == 0) {
        r->blocked = g_ascii_strtoull(val, NULL, 10);
    } else if (strcmp(key, "dirs") == 0) {
        r->dirs = g_ascii_strtoull(val, NULL, 10);
    } else if (strcmp(key, "revision") == 0 && *val == '"') {
        g_clear_pointer(&r->revision, g_free);
        parse_json_string(val, &r->revision);
    } else if (strcmp(key, "error") == 0 && *val == '"') {
        g_clear_pointer(&r->error, g_free);
        parse_json_string(val, &r->error);
    } else if (strcmp(key, "id") == 0 && g_ascii_isdigit(*val)) {
        r->op_id = g_ascii_strtoull(val, NULL, 10);
    } else if (strcmp(key, "done") == 0) {
        r->done = g_str_has_prefix(val, "true");
    } else if (strcmp(key, "succeeded") == 0 && g_ascii_isdigit(*val)) {
        r->succeeded = g_ascii_strtoull(val, NULL, 10);
    } else if (strcmp(key, "skipped") == 0 && g_ascii_isdigit(*val)) {
        r->skipped = g_ascii_strtoull(val, NULL, 10);
    } else if (strcmp(key, "failed") == 0 && g_ascii_isdigit(*val)) {
        r->failed = g_ascii_strtoull(val, NULL, 10);
    } else if (strcmp(key, "items") == 0 && *val == '[') {
        const char *p = skip_ws(val + 1);
        if (!r->items)
            r->items = g_ptr_array_new_with_free_func(entry_state_free);
        while (p && *p && *p != ']') {
            EntryState *e = g_new0(EntryState, 1);
            e->progress = -1;
            const char *after = parse_json_object(p, parse_status_item_field, e);
            if (!after) {
                entry_state_free(e);
                break;
            }
            if (e->uri) {
                g_ptr_array_add(r->items, e);
            } else {
                /* Might be operation result items carrying a reason. */
                parse_json_object(p, parse_op_item_field, &r->reason);
                entry_state_free(e);
            }
            p = skip_ws(after);
            if (*p == ',') p = skip_ws(p + 1);
        }
    }
}

static gboolean
parse_rpc_reply(const char *line, RpcReply *out)
{
    memset(out, 0, sizeof(*out));
    if (!line) return FALSE;
    return parse_json_object(line, parse_reply_field, out) != NULL;
}

/* C12: unified delete selection limits shared with the Python extension.
 * Both the preview and the apply request shapes must fit, each batch holds at
 * most 512 URIs, and every serialized request (including the trailing
 * newline) stays within 512 KiB. */
#define FNSYNC_DELETE_MAX_URIS  512
#define FNSYNC_DELETE_MAX_BYTES (512 * 1024)

/* Serialize one request shape and return its byte length including newline. */
static gsize
delete_request_length(const char *method, const char *action, GPtrArray *uris, guint start, guint end)
{
    GString *req = g_string_new("{\"v\":1,\"method\":");
    json_append_escaped(req, method);
    if (action) {
        g_string_append(req, ",\"action\":");
        json_append_escaped(req, action);
    }
    g_string_append(req, ",\"uris\":[");
    for (guint i = start; i < end; i++) {
        if (i > start) g_string_append_c(req, ',');
        json_append_escaped(req, (const char *)g_ptr_array_index(uris, i));
    }
    g_string_append(req, "]}\n");
    gsize len = req->len;
    g_string_free(req, TRUE);
    return len;
}

/* Split the URI array into batch ranges [start,end) that satisfy both request
 * shapes. Ranges are appended as pairs of guint into `bounds` (start, end).
 * Returns FALSE when a single URI can never fit: the caller must refuse the
 * whole selection before any preview is sent. */
static gboolean
delete_split_batches(GPtrArray *uris, GArray *bounds)
{
    if (uris->len == 0) return TRUE;
    guint start = 0, end = 0;
    while (end < uris->len) {
        guint next = end + 1;
        if (delete_request_length("delete_preview", NULL, uris, start, next) > FNSYNC_DELETE_MAX_BYTES
            || delete_request_length("apply", "delete", uris, start, next) > FNSYNC_DELETE_MAX_BYTES
            || next - start > FNSYNC_DELETE_MAX_URIS) {
            if (next - start <= 1) return FALSE; /* a single URI exceeds the cap */
            g_array_append_val(bounds, start);
            g_array_append_val(bounds, end);
            start = end;
            continue;
        }
        end = next;
    }
    if (end > start) {
        g_array_append_val(bounds, start);
        g_array_append_val(bounds, end);
    }
    return TRUE;
}

static gboolean
ipc_query_status(GPtrArray *uris, GPtrArray **items_out)
{
    GString *req = g_string_new("{\"v\":1,\"method\":\"status\",\"uris\":[");
    for (guint i = 0; i < uris->len; i++) {
        if (i > 0) g_string_append_c(req, ',');
        json_append_escaped(req, (const char *)g_ptr_array_index(uris, i));
    }
    g_string_append(req, "]}\n");
    gchar *line = ipc_request_raw(req->str);
    g_string_free(req, TRUE);
    if (!line) return FALSE;

    RpcReply rep;
    gboolean ok = parse_rpc_reply(line, &rep) && rep.ok;
    g_free(line);
    if (ok) {
        *items_out = rep.items ? g_ptr_array_ref(rep.items)
                               : g_ptr_array_new_with_free_func(entry_state_free);
    }
    rpc_reply_clear(&rep);
    return ok;
}

/* -------------------------------------------------------------------------- */
/* Notifications                                                              */
/* -------------------------------------------------------------------------- */
static void
send_notification(const char *body, gboolean is_error)
{
    const char *title = is_error
        ? tr3("飞牛同步操作失败", "FNSync action failed", "FNSync 操作に失敗しました")
        : tr3("飞牛同步", "FNSync", "FNSync");
    const char *icon_name = is_error ? "fnsync-conflict" : "fnsync";

    GApplication *app = g_application_get_default();
    if (app) {
        GNotification *n = g_notification_new(title);
        g_notification_set_body(n, body);
        GIcon *icon = g_themed_icon_new(icon_name);
        g_notification_set_icon(n, icon);
        g_object_unref(icon);
        if (is_error)
            g_notification_set_priority(n, G_NOTIFICATION_PRIORITY_HIGH);
        g_application_send_notification(app, NULL, n);
        g_object_unref(n);
        return;
    }
    gchar *ns = g_find_program_in_path("notify-send");
    if (ns) {
        gchar *argv[10];
        int k = 0;
        argv[k++] = ns;
        argv[k++] = "-a";
        argv[k++] = (gchar *)tr3("飞牛同步", "FNSync", "FNSync");
        argv[k++] = "-i";
        argv[k++] = (gchar *)icon_name;
        if (is_error) {
            argv[k++] = "-u";
            argv[k++] = "critical";
        }
        argv[k++] = (gchar *)title;
        argv[k++] = (gchar *)body;
        argv[k++] = NULL;
        g_spawn_async(NULL, argv, NULL, G_SPAWN_SEARCH_PATH, NULL, NULL, NULL, NULL);
        g_free(ns);
    }
}

/* -------------------------------------------------------------------------- */
/* Provider GObject                                                           */
/* -------------------------------------------------------------------------- */
typedef struct {
    GWeakRef file;
} WeakFile;

static void
weak_file_free(gpointer p)
{
    WeakFile *wf = p;
    if (!wf) return;
    g_weak_ref_clear(&wf->file);
    g_free(wf);
}



static SubContext *
sub_context_new(GObject *provider)
{
    SubContext *c = g_new0(SubContext, 1);
    c->refcount = 1;
    g_weak_ref_init(&c->provider, provider);
    return c;
}

static SubContext *
sub_context_ref(SubContext *c)
{
    g_atomic_int_inc(&c->refcount);
    return c;
}

static void
sub_context_unref(SubContext *c)
{
    if (!c) return;
    if (g_atomic_int_dec_and_test(&c->refcount)) {
        g_weak_ref_clear(&c->provider);
        g_free(c);
    }
}

/* Grouping helpers used from the subscription and poll paths. */
static gboolean places_on_authorisation(FNSyncProvider *self, gboolean authorised);
static void places_request_refresh(FNSyncProvider *self, gboolean force);
static void places_push_authorisation(SubContext *ctx, gboolean authorised);
static gboolean places_lookup_mount(const gchar *root, guint64 expected, guint64 *found);
static void places_emit_changed(GMount *mount, GVolumeMonitor *monitor, gpointer user_data);

struct _FNSyncProvider {
    GObject     parent_instance;
    GHashTable *files;        /* uri -> WeakFile* */
    GHashTable *states;       /* uri -> EntryState* */
    GHashTable *missed_since; /* uri -> gint64* */
    GHashTable *pending;      /* uri -> NautilusFileInfo* (ref held until flush completes) */
    GHashTable *operations;   /* guint64* -> guint64* */
    gchar      *revision;
    gint64      disconnected_since;
    gboolean    has_disconnected_since;
    gboolean    busy;
    guint       flush_id;
    guint       poll_id;
    guint       activity_id;
    guint       activity_tick;
    GThreadPool *worker;
    SubContext  *sub_ctx;
    /* File-manager grouping: owned GVolumeMonitor shadow counts. */
    GVolumeMonitor *monitor;
    gulong      mount_added_id;
    gulong      mount_removed_id;
    PlacesOwned *hidden;
    gboolean    places_authorised;
    guint       places_generation;
    GPtrArray  *places_allowed;   /* PlacesCandidate* verified by the daemon */
    gboolean    places_inflight;
    gboolean    places_refresh_pending;
    gint64      places_last_refresh;
};

typedef struct { GObjectClass parent_class; } FNSyncProviderClass;

static GType fnsync_provider_get_type(void);
static void  fnsync_menu_provider_iface_init(NautilusMenuProviderInterface *iface);
static void  fnsync_info_provider_iface_init(NautilusInfoProviderInterface *iface);
static void  fnsync_column_provider_iface_init(NautilusColumnProviderInterface *iface);
static void  fnsync_properties_provider_iface_init(NautilusPropertiesModelProviderInterface *iface);

G_DEFINE_TYPE_WITH_CODE(
    FNSyncProvider,
    fnsync_provider,
    G_TYPE_OBJECT,
    G_IMPLEMENT_INTERFACE(NAUTILUS_TYPE_INFO_PROVIDER, fnsync_info_provider_iface_init)
    G_IMPLEMENT_INTERFACE(NAUTILUS_TYPE_MENU_PROVIDER, fnsync_menu_provider_iface_init)
    G_IMPLEMENT_INTERFACE(NAUTILUS_TYPE_COLUMN_PROVIDER, fnsync_column_provider_iface_init)
    G_IMPLEMENT_INTERFACE(NAUTILUS_TYPE_PROPERTIES_MODEL_PROVIDER, fnsync_properties_provider_iface_init)
)

/* Tell listeners that the hidden state of this mount changed. */
typedef void (*PlacesNotifyFunc)(GMount *mount, GVolumeMonitor *monitor, gpointer user_data);

static void
places_emit_changed(GMount *mount, GVolumeMonitor *monitor, gpointer user_data)
{
    (void) user_data;
    g_signal_emit_by_name(mount, "changed");
    if (monitor)
        g_signal_emit_by_name(monitor, "mount-changed", mount);
}

/* Drop every owned count, reporting exactly one signal per object. */
static void
places_release_all(PlacesOwned *o, GVolumeMonitor *monitor,
                   PlacesNotifyFunc notify, gpointer user_data)
{
    if (!o) return;
    /* Hold one reference per object for the whole loop: removing it from the
     * hash table would otherwise be the last reference. */
    GList *mounts = NULL;
    GHashTableIter iter;
    gpointer key;
    g_hash_table_iter_init(&iter, o->owned);
    while (g_hash_table_iter_next(&iter, &key, NULL))
        mounts = g_list_prepend(mounts, g_object_ref(key));
    for (GList *it = mounts; it; it = it->next) {
        GMount *mount = G_MOUNT(it->data);
        /* The strong reference we hold keeps the object alive while the
         * notification runs; the hash entry is dropped by the helper. */
        gboolean changed = places_set_hidden(o, mount, FALSE);
        if (changed && notify) notify(mount, monitor, user_data);
    }
    g_list_free_full(mounts, g_object_unref);
}
/* -------------------------------------------------------------------------- */
/* File-manager grouping: owned mount hiding                                   */
/*                                                                             */
/* The daemon decides which on-demand roots may be hidden. This process only   */
/* acts on that decision after re-reading its own mountinfo: a device row is   */
/* hidden only when the daemon's root, the kernel mount ID and the GMount root */
/* agree, so a USB stick, another FUSE mount or a stale reply is never touched. */
/* -------------------------------------------------------------------------- */

typedef struct {
    GWeakRef        provider;
    guint           generation;
    gboolean        authorised;
    GPtrArray      *allowed;   /* PlacesCandidate* from the daemon */
    GPtrArray      *verified;  /* PlacesCandidate* confirmed by mountinfo */
    GVolumeMonitor *monitor;   /* weak; NULL when the provider went away */
} PlacesQuery;

static void
places_query_free(gpointer p)
{
    PlacesQuery *q = p;
    if (!q) return;
    g_weak_ref_clear(&q->provider);
    places_set_free(q->allowed);
    places_set_free(q->verified);
    g_free(q);
}

/*
 * Read-only lookup of this process's own mountinfo for `root`.
 *
 * Returns FALSE unless exactly one row names that path, its type is
 * `fuse`/`fuse.fnsync` and its source is `fnsync`. When `expected` is non-zero
 * the kernel mount ID must equal it as well, which is how a reply is matched
 * to the mount it was produced for.
 */
static gboolean
places_lookup_mount(const gchar *root, guint64 expected, guint64 *found)
{
    gchar *data = NULL;
    if (!g_file_get_contents("/proc/self/mountinfo", &data, NULL, NULL))
        return FALSE;

    gboolean unique = FALSE;
    guint matches = 0;
    guint64 id = 0;
    gchar **lines = g_strsplit(data, "\n", -1);
    for (gchar **line = lines; *line; line++) {
        if (**line == '\0') continue;
        gchar *sep = strstr(*line, " - ");
        if (!sep) continue;
        gchar *left = g_strndup(*line, (gsize)(sep - *line));
        gchar **fields = g_strsplit(left, " ", 6);
        g_free(left);
        gboolean match = FALSE;
        if (fields[0] && fields[4] && fields[5]) {
            GString *decoded = g_string_sized_new(strlen(fields[4]));
            for (const gchar *c = fields[4]; *c; c++) {
                if (*c == '\\' && c[1] && c[2] && c[3]) {
                    if (!strncmp(c + 1, "040", 3)) { g_string_append_c(decoded, ' '); c += 3; continue; }
                    if (!strncmp(c + 1, "011", 3)) { g_string_append_c(decoded, '\t'); c += 3; continue; }
                    if (!strncmp(c + 1, "012", 3)) { g_string_append_c(decoded, '\n'); c += 3; continue; }
                    if (!strncmp(c + 1, "134", 3)) { g_string_append_c(decoded, '\\'); c += 3; continue; }
                }
                g_string_append_c(decoded, *c);
            }
            match = g_strcmp0(decoded->str, root) == 0;
            g_string_free(decoded, TRUE);
        }
        g_strfreev(fields);
        if (!match) continue;
        if (++matches > 1) { unique = FALSE; break; }
        gchar **rfields = g_strsplit(sep + 3, " ", 3);
        gboolean fnsync = rfields[0] && rfields[1] &&
            (!strcmp(rfields[0], "fuse") || !strcmp(rfields[0], "fuse.fnsync")) &&
            !strcmp(rfields[1], "fnsync");
        g_strfreev(rfields);
        if (!fnsync) continue;
        if (unique) { unique = FALSE; id = 0; break; }
        gchar *head = g_strdup(*line);
        gchar *space = strchr(head, ' ');
        if (space) *space = '\0';
        guint64 parsed = g_ascii_strtoull(head, NULL, 10);
        gboolean valid = head[0] >= '0' && head[0] <= '9' && parsed > 0;
        g_free(head);
        if (!valid) { unique = FALSE; id = 0; break; }
        unique = TRUE;
        id = parsed;
    }
    g_strfreev(lines);
    g_free(data);

    if (!unique) return FALSE;
    if (expected != 0 && id != expected) return FALSE;
    if (found) *found = id;
    return TRUE;
}

/* Path of the local file a mount exposes, or NULL for non-local mounts. */
static gchar *
places_mount_root_path(GMount *mount)
{
    GFile *root = g_mount_get_root(mount);
    if (!root) return NULL;
    gchar *path = g_file_is_native(root) ? g_file_get_path(root) : NULL;
    g_object_unref(root);
    if (!path || path[0] != '/') {
        g_free(path);
        return NULL;
    }
    return path;
}

static void places_request_refresh(FNSyncProvider *self, gboolean force);

/*
 * Bring the owned set in line with `verified`. Called on the main loop only:
 * each real transition emits exactly one set of notifications.
 */
static void
places_apply(FNSyncProvider *self, GPtrArray *verified)
{
    if (!self->hidden) return;
    if (!self->places_authorised || !verified || verified->len == 0) {
        places_release_all(self->hidden, self->monitor, places_emit_changed, NULL);
        return;
    }
    /* First release objects that no longer match. */
    GList *owned = g_hash_table_get_keys(self->hidden->owned);
    for (GList *it = owned; it; it = it->next) g_object_ref(it->data);
    for (GList *it = owned; it; it = it->next) {
        GMount *mount = G_MOUNT(it->data);
        gchar *root = places_mount_root_path(mount);
        gboolean keep = FALSE;
        if (root) {
            for (guint i = 0; i < verified->len && !keep; i++) {
                PlacesCandidate *c = g_ptr_array_index(verified, i);
                keep = g_strcmp0(c->root, root) == 0;
            }
        }
        g_free(root);
        if (!keep && places_set_hidden(self->hidden, mount, FALSE))
            places_emit_changed(mount, self->monitor, NULL);
    }
    g_list_free_full(owned, g_object_unref);
    /* Then hide every verified object that is not owned yet. */
    if (self->monitor) {
        GList *mounts = g_volume_monitor_get_mounts(self->monitor);
        for (GList *it = mounts; it; it = it->next) {
            GMount *mount = G_MOUNT(it->data);
            gchar *root = places_mount_root_path(mount);
            gboolean want = FALSE;
            if (root) {
                for (guint i = 0; i < verified->len && !want; i++) {
                    PlacesCandidate *c = g_ptr_array_index(verified, i);
                    want = g_strcmp0(c->root, root) == 0;
                }
            }
            g_free(root);
            if (want && places_set_hidden(self->hidden, mount, TRUE))
                places_emit_changed(mount, self->monitor, NULL);
        }
        g_list_free_full(mounts, g_object_unref);
    }
}

static void
places_on_mount_removed(GVolumeMonitor *monitor, GMount *mount, gpointer user_data)
{
    (void) monitor;
    FNSyncProvider *self = user_data;
    if (!self->hidden) return;
    /* Release this object only, and re-check soon in case a new object with
     * the same root appeared. The old object never lends its count. */
    if (places_set_hidden(self->hidden, mount, FALSE))
        places_emit_changed(mount, self->monitor, NULL);
    self->places_generation++;
    places_request_refresh(self, TRUE);
}

static void
places_on_mount_added(GVolumeMonitor *monitor, GMount *mount, gpointer user_data)
{
    (void) monitor;
    (void) mount;
    FNSyncProvider *self = user_data;
    self->places_generation++;
    places_request_refresh(self, TRUE);
}

/* Drop the monitor and every owned count. Safe to call more than once. */
static void
places_stop(FNSyncProvider *self, gboolean emit)
{
    /* Events must not re-enter the teardown that removed the handlers. */
    gboolean had_monitor = self->monitor != NULL;
    if (self->monitor) {
        if (self->mount_added_id) g_signal_handler_disconnect(self->monitor, self->mount_added_id);
        if (self->mount_removed_id) g_signal_handler_disconnect(self->monitor, self->mount_removed_id);
        self->mount_added_id = 0;
        self->mount_removed_id = 0;
    }
    self->places_generation++;
    if (self->hidden) {
        places_release_all(self->hidden,
                           emit ? self->monitor : NULL,
                           places_emit_changed, NULL);
    }
    g_clear_object(&self->monitor);
    (void) had_monitor;
    self->places_authorised = FALSE;
    places_set_free(self->places_allowed);
    self->places_allowed = NULL;
}

static void
places_ensure_monitor(FNSyncProvider *self)
{
    if (self->monitor) return;
    self->monitor = g_volume_monitor_get();
    if (!self->monitor) return;
    self->mount_added_id = g_signal_connect(self->monitor, "mount-added",
                                            G_CALLBACK(places_on_mount_added), self);
    self->mount_removed_id = g_signal_connect(self->monitor, "mount-removed",
                                              G_CALLBACK(places_on_mount_removed), self);
}

static gboolean places_on_list(gpointer user_data);

static gpointer
places_query_thread(gpointer user_data)
{
    PlacesQuery *q = user_data;
    gchar *line = ipc_request_raw("{\"v\":1,\"method\":\"list\"}\n");
    q->allowed = places_set_new();
    q->verified = places_set_new();
    gboolean places = FALSE;
    GPtrArray *list = NULL;
    /* The reply carries the authorisation of the moment it was produced. */
    q->authorised = places_parse_frame(line, &places, &list) && places;
    g_free(line);
    if (q->authorised && list) {
        for (guint i = 0; i < list->len; i++) {
            PlacesCandidate *c = g_ptr_array_index(list, i);
            g_ptr_array_add(q->allowed, places_candidate_copy(c));
            guint64 id = 0;
            if (places_lookup_mount(c->root, c->mount_id, &id))
                g_ptr_array_add(q->verified, places_candidate_copy(c));
        }
    }
    places_set_free(list);
    g_idle_add(places_on_list, q);
    return NULL;
}

static gboolean
places_on_list(gpointer user_data)
{
    PlacesQuery *q = user_data;
    FNSyncProvider *self = (FNSyncProvider *)g_weak_ref_get(&q->provider);
    if (!self) { places_query_free(q); return G_SOURCE_REMOVE; }
    self->places_inflight = FALSE;
    /* A reply for an older topology or an ended session never applies. */
    if (q->generation != self->places_generation) {
        if (self->places_authorised) places_request_refresh(self, TRUE);
        g_object_unref(self);
        places_query_free(q);
        return G_SOURCE_REMOVE;
    }
    self->places_inflight = FALSE;
    if (q->authorised && self->places_authorised) places_apply(self, q->verified);
    else places_apply(self, NULL);
    self->places_last_refresh = g_get_monotonic_time();
    if (self->places_refresh_pending) {
        self->places_refresh_pending = FALSE;
        places_request_refresh(self, FALSE);
    }
    g_object_unref(self);
    places_query_free(q);
    return G_SOURCE_REMOVE;
}

/*
 * Ask for one list reply. Concurrent requests are coalesced into a single
 * follow-up so a busy mount topology cannot spawn a request per signal.
 */
static void
places_request_refresh(FNSyncProvider *self, gboolean force)
{
    if (!self->places_authorised) return;
    if (self->places_inflight) {
        self->places_refresh_pending = TRUE;
        return;
    }
    if (!force && self->places_last_refresh &&
        g_get_monotonic_time() - self->places_last_refresh < G_TIME_SPAN_SECOND) {
        return;
    }
    self->places_inflight = TRUE;
    self->places_refresh_pending = FALSE;
    PlacesQuery *q = g_new0(PlacesQuery, 1);
    g_weak_ref_init(&q->provider, G_OBJECT(self));
    q->generation = self->places_generation;
    q->authorised = FALSE;

    GThread *thread = g_thread_new("fnsync-places", places_query_thread, q);
    g_thread_unref(thread);
}

/*
 * Apply a subscribe frame on the main loop. `authorised` is the exact `places`
 * field; a missing or false value withdraws every owned count immediately
 * instead of waiting for the next poll.
 */
/*
 * Apply one authorisation decision. A request that is still in flight belongs
 * to the previous decision and its result is dropped by the generation check.
 */
static gboolean
places_on_authorisation(FNSyncProvider *self, gboolean authorised)
{
    if (self->places_authorised == authorised && authorised) return FALSE;
    self->places_generation++;
    self->places_authorised = authorised;
    if (authorised) {
        places_ensure_monitor(self);
        places_request_refresh(self, TRUE);
        return TRUE;
    }
    places_stop(self, TRUE);
    return TRUE;
}

static void schedule_flush(FNSyncProvider *self);
static void ensure_activity(FNSyncProvider *self);

static void
queue_all_tracked(FNSyncProvider *self)
{
    GHashTableIter iter;
    gpointer k, v;
    g_hash_table_iter_init(&iter, self->files);
    while (g_hash_table_iter_next(&iter, &k, &v)) {
        WeakFile *wf = v;
        GObject *obj = g_weak_ref_get(&wf->file);
        if (!obj) {
            g_hash_table_remove(self->states, k);
            g_hash_table_remove(self->missed_since, k);
            g_hash_table_iter_remove(&iter);
        } else {
            g_hash_table_replace(self->pending, g_strdup(k), obj);
        }
    }
    schedule_flush(self);
}

/*
 * Hand one authorisation decision to the GLib main loop.
 *
 * The worker thread never touches a GMount; it only queues the decision and
 * lets the idle handler own every shadow count.
 */
typedef struct {
    SubContext     *ctx;
    gboolean        authorised;
} PlacesSignal;

static gboolean
on_places_signal(gpointer ud)
{
    PlacesSignal *sig = ud;
    GObject *obj = g_weak_ref_get(&sig->ctx->provider);
    if (obj) {
        places_on_authorisation((FNSyncProvider *) obj, sig->authorised);
        g_object_unref(obj);
    }
    sub_context_unref(sig->ctx);
    g_free(sig);
    return G_SOURCE_REMOVE;
}

static void
places_push_authorisation(SubContext *ctx, gboolean authorised)
{
    PlacesSignal *sig = g_new0(PlacesSignal, 1);
    sig->ctx = sub_context_ref(ctx);
    sig->authorised = authorised;
    g_idle_add(on_places_signal, sig);
}

typedef struct {
    FNSyncProvider *self;
    gchar          *revision;
} PushMsg;

static gboolean
on_push_idle(gpointer ud)
{
    PushMsg *m = ud;
    /* Only the `<pid>:<epoch>` prefix changes when mounts register or places
     * aliases update; per-file transfer ticks change later segments only. */
    gchar *prev_epoch = NULL;
    gchar *next_epoch = NULL;
    if (m->self->revision) {
        const char *c1 = strchr(m->self->revision, ':');
        const char *c2 = c1 ? strchr(c1 + 1, ':') : NULL;
        prev_epoch = c2 ? g_strndup(m->self->revision, (gsize)(c2 - m->self->revision))
                        : g_strdup(m->self->revision);
    }
    if (m->revision) {
        const char *c1 = strchr(m->revision, ':');
        const char *c2 = c1 ? strchr(c1 + 1, ':') : NULL;
        next_epoch = c2 ? g_strndup(m->revision, (gsize)(c2 - m->revision))
                        : g_strdup(m->revision);
    }
    gboolean epoch_changed = next_epoch && g_strcmp0(prev_epoch, next_epoch) != 0;
    g_free(prev_epoch);
    g_free(next_epoch);

    if (m->revision && g_strcmp0(m->revision, m->self->revision) != 0) {
        g_free(m->self->revision);
        m->self->revision = g_strdup(m->revision);
        queue_all_tracked(m->self);
        if (epoch_changed && m->self->places_authorised)
            places_request_refresh(m->self, TRUE);
    }
    g_object_unref(m->self);
    g_free(m->revision);
    g_free(m);
    return G_SOURCE_REMOVE;
}

static gpointer
subscriber_thread(gpointer ud)
{
    SubContext *ctx = ud;
    while (!g_atomic_int_get(&ctx->stop_flag)) {
        int fd = ipc_connect(5);
        if (fd >= 0) {
            const char *sub = "{\"v\":1,\"method\":\"subscribe\"}\n";
            if (ipc_write_all(fd, sub, strlen(sub))) {
                gchar *ack = NULL;
                IpcReadStatus ack_status = ipc_read_line_timed(fd, 64 * 1024, 5000, &ack);
                RpcReply r = { 0 };
                if (ack_status == IPC_READ_OK && parse_rpc_reply(ack, &r) && r.ok) {
                    rpc_reply_clear(&r);
                    {
                        gboolean authorised = FALSE;
                        /* The first packet carries the hiding authorisation. */
                        if (places_parse_frame(ack, &authorised, NULL))
                            places_push_authorisation(ctx, authorised);
                    }
                    g_free(ack);
                    while (!g_atomic_int_get(&ctx->stop_flag)) {
                        gchar *line = NULL;
                        IpcReadStatus st = ipc_read_line_timed(fd, 64 * 1024, SUBSCRIBER_POLL_MS, &line);
                        if (st == IPC_READ_TIMEOUT)
                            continue;
                        if (st != IPC_READ_OK)
                            break;
                        RpcReply ev = { 0 };
                        /* Authorisation is independent of the revision parser.
                         * Any malformed frame withdraws our own hidden set. */
                        gboolean authorised = FALSE;
                        gboolean valid = places_parse_frame(line, &authorised, NULL);
                        places_push_authorisation(ctx, valid && authorised);
                        if (parse_rpc_reply(line, &ev) && ev.revision) {
                            GObject *obj = g_weak_ref_get(&ctx->provider);
                            if (obj) {
                                PushMsg *m = g_new0(PushMsg, 1);
                                m->self = (FNSyncProvider *)obj;
                                m->revision = g_strdup(ev.revision);
                                g_idle_add(on_push_idle, m);
                            }
                        }
                        rpc_reply_clear(&ev);
                        g_free(line);
                    }
                } else {
                    rpc_reply_clear(&r);
                    g_free(ack);
                }
            }
            close(fd);
        }
        places_push_authorisation(ctx, FALSE);
        for (int i = 0; i < 20 && !g_atomic_int_get(&ctx->stop_flag); i++)
            g_usleep(100 * 1000);
    }
    sub_context_unref(ctx);
    return NULL;
}

/* Worker task framework */
typedef enum {
    JOB_FLUSH,
    JOB_POLL,
    JOB_APPLY,
    JOB_ACTIVATE,
} JobKind;

typedef struct {
    JobKind         kind;
    FNSyncProvider *self;
    GPtrArray      *uris;        /* char* */
    GHashTable     *file_refs;   /* uri -> NautilusFileInfo* */
    gchar          *action;
    GArray         *ops;         /* guint64 */
    /* Results filled in worker thread */
    gboolean        ok;
    GPtrArray      *status_items;/* EntryState* */
    gchar          *revision;
    GPtrArray      *op_results;  /* OpOutcome* */
    GArray         *new_ops;     /* guint64 */
} WorkerJob;

typedef struct {
    guint64  id;
    gboolean gone;
    gboolean done;
    gchar   *message;
    guint64  succeeded;
    guint64  skipped;
    guint64  failed;
    gchar   *reason;
} OpOutcome;

static void
op_outcome_free(gpointer p)
{
    OpOutcome *o = p;
    if (!o) return;
    g_free(o->message);
    g_free(o->reason);
    g_free(o);
}

static void
worker_job_free(WorkerJob *j)
{
    if (!j) return;
    g_clear_object(&j->self);
    g_clear_pointer(&j->uris, g_ptr_array_unref);
    g_clear_pointer(&j->file_refs, g_hash_table_unref);
    g_free(j->action);
    g_clear_pointer(&j->ops, g_array_unref);
    g_clear_pointer(&j->status_items, g_ptr_array_unref);
    g_free(j->revision);
    g_clear_pointer(&j->op_results, g_ptr_array_unref);
    g_clear_pointer(&j->new_ops, g_array_unref);
    g_free(j);
}

static void
mark_disconnected(FNSyncProvider *self)
{
    gint64 now = g_get_monotonic_time();
    g_clear_pointer(&self->revision, g_free);
    g_hash_table_remove_all(self->pending);
    if (g_hash_table_size(self->states) == 0)
        return;
    if (!self->has_disconnected_since) {
        self->disconnected_since = now;
        self->has_disconnected_since = TRUE;
        return;
    }
    if (now - self->disconnected_since < DISCONNECT_GRACE_US)
        return;

    GList *keys = g_hash_table_get_keys(self->states);
    for (GList *l = keys; l; l = l->next) {
        WeakFile *wf = g_hash_table_lookup(self->files, l->data);
        GObject *obj = wf ? g_weak_ref_get(&wf->file) : NULL;
        if (obj) {
            nautilus_file_info_invalidate_extension_info((NautilusFileInfo *)obj);
            g_object_unref(obj);
        }
    }
    g_list_free(keys);
    g_hash_table_remove_all(self->states);
    g_hash_table_remove_all(self->missed_since);
    nautilus_menu_provider_emit_items_updated_signal((NautilusMenuProvider *)self);
}

static gboolean
worker_complete_idle(gpointer ud)
{
    WorkerJob *j = ud;
    FNSyncProvider *self = j->self;
    gint64 now = g_get_monotonic_time();

    if (j->kind == JOB_FLUSH) {
        self->busy = FALSE;
        if (!j->ok) {
            mark_disconnected(self);
        } else {
            self->has_disconnected_since = FALSE;
            gboolean any_changed = FALSE;
            for (guint i = 0; j->status_items && i < j->status_items->len; i++) {
                EntryState *item = g_ptr_array_index(j->status_items, i);
                if (!item->uri) continue;
                if (item->state) {
                    g_hash_table_remove(self->missed_since, item->uri);
                    EntryState *prev = g_hash_table_lookup(self->states, item->uri);
                    if (!entry_state_equal(prev, item)) {
                        g_hash_table_replace(self->states, g_strdup(item->uri), entry_state_copy(item));
                        NautilusFileInfo *fi = g_hash_table_lookup(j->file_refs, item->uri);
                        if (fi) nautilus_file_info_invalidate_extension_info(fi);
                        any_changed = TRUE;
                    }
                } else if (g_hash_table_contains(self->states, item->uri)) {
                    gint64 *first = g_hash_table_lookup(self->missed_since, item->uri);
                    if (!first) {
                        first = g_new(gint64, 1);
                        *first = now;
                        g_hash_table_replace(self->missed_since, g_strdup(item->uri), first);
                    } else if (now - *first >= PARTIAL_MISS_GRACE_US) {
                        g_hash_table_remove(self->states, item->uri);
                        g_hash_table_remove(self->missed_since, item->uri);
                        NautilusFileInfo *fi = g_hash_table_lookup(j->file_refs, item->uri);
                        if (fi) nautilus_file_info_invalidate_extension_info(fi);
                        any_changed = TRUE;
                    }
                }
            }
            if (any_changed)
                nautilus_menu_provider_emit_items_updated_signal((NautilusMenuProvider *)self);
            ensure_activity(self);
        }
        schedule_flush(self);
    } else if (j->kind == JOB_POLL) {
        self->busy = FALSE;
        if (!j->ok) {
            mark_disconnected(self);
        } else {
            if (j->revision && g_strcmp0(self->revision, j->revision) != 0) {
                g_free(self->revision);
                self->revision = g_strdup(j->revision);
                queue_all_tracked(self);
            }
            for (guint i = 0; j->op_results && i < j->op_results->len; i++) {
                OpOutcome *o = g_ptr_array_index(j->op_results, i);
                if (o->gone || o->done) {
                    g_hash_table_remove(self->operations, &o->id);
                    if (o->gone) {
                        send_notification(
                            tr3("客户端连接已断开", "FNSync disconnected", "クライアントとの接続が切れました"),
                            TRUE);
                    } else if (o->failed > 0) {
                        gchar *msg = g_strdup_printf(
                            tr3("成功 %" G_GUINT64_FORMAT "，跳过 %" G_GUINT64_FORMAT "，失败 %" G_GUINT64_FORMAT "%s%s",
                                "%" G_GUINT64_FORMAT " succeeded, %" G_GUINT64_FORMAT " skipped, %" G_GUINT64_FORMAT " failed%s%s",
                                "成功 %" G_GUINT64_FORMAT "、スキップ %" G_GUINT64_FORMAT "、失敗 %" G_GUINT64_FORMAT "%s%s"),
                            o->succeeded, o->skipped, o->failed,
                            (o->reason && o->reason[0]) ? "\n" : "",
                            (o->reason && o->reason[0]) ? o->reason : "");
                        send_notification(msg, TRUE);
                        g_free(msg);
                    } else if (o->message) {
                        gchar *msg = g_strdup_printf(tr3(
                            "本地删除已登记 %" G_GUINT64_FORMAT " 项，等待同步到 NAS；跳过 %" G_GUINT64_FORMAT "，失败 %" G_GUINT64_FORMAT,
                            "%" G_GUINT64_FORMAT " local deletions registered, pending sync to NAS; %" G_GUINT64_FORMAT " skipped, %" G_GUINT64_FORMAT " failed",
                            "ローカル削除 %" G_GUINT64_FORMAT " 件を登録、NAS への同期待ち。スキップ %" G_GUINT64_FORMAT "、失敗 %" G_GUINT64_FORMAT),
                            o->succeeded, o->skipped, o->failed);
                        send_notification(msg, FALSE);
                        g_free(msg);
                    } else if (o->succeeded >= BATCH_NOTIFY_THRESHOLD) {
                        gchar *msg = g_strdup_printf(
                            tr3("操作已完成（共 %" G_GUINT64_FORMAT " 项）",
                                "Completed (%" G_GUINT64_FORMAT " items)",
                                "操作が完了しました（全 %" G_GUINT64_FORMAT " 件）"),
                            o->succeeded);
                        send_notification(msg, FALSE);
                        g_free(msg);
                    }
                }
            }
        }
        schedule_flush(self);
    } else if (j->kind == JOB_APPLY) {
        if (j->new_ops) {
            for (guint i = 0; i < j->new_ops->len; i++) {
                guint64 *key = g_new(guint64, 1);
                *key = g_array_index(j->new_ops, guint64, i);
                g_hash_table_replace(self->operations, key, key);
            }
        }
        if (!j->ok) {
            mark_disconnected(self);
            send_notification(
                tr3("客户端连接已断开", "FNSync disconnected", "クライアントとの接続が切れました"),
                TRUE);
        }
    } else if (j->kind == JOB_ACTIVATE) {
        if (!j->ok) {
            send_notification(
                tr3("客户端连接已断开", "FNSync disconnected", "クライアントとの接続が切れました"),
                TRUE);
        }
    }

    worker_job_free(j);
    return G_SOURCE_REMOVE;
}

static void
worker_run(gpointer data, gpointer user_data)
{
    (void)user_data;
    WorkerJob *j = data;
    if (j->kind == JOB_FLUSH) {
        j->ok = ipc_query_status(j->uris, &j->status_items);
    } else if (j->kind == JOB_POLL) {
        gchar *line = ipc_request_raw("{\"v\":1,\"method\":\"changes\"}\n");
        RpcReply rep;
        if (parse_rpc_reply(line, &rep) && rep.ok) {
            j->ok = TRUE;
            j->revision = g_strdup(rep.revision);
        }
        rpc_reply_clear(&rep);
        g_free(line);
        if (j->ok && j->ops && j->ops->len > 0) {
            j->op_results = g_ptr_array_new_with_free_func(op_outcome_free);
            for (guint i = 0; i < j->ops->len; i++) {
                guint64 id = g_array_index(j->ops, guint64, i);
                gchar *req = g_strdup_printf("{\"v\":1,\"method\":\"operation\",\"id\":%" G_GUINT64_FORMAT "}\n", id);
                gchar *op_line = ipc_request_raw(req);
                g_free(req);
                OpOutcome *o = g_new0(OpOutcome, 1);
                o->id = id;
                RpcReply op_rep;
                if (!op_line) {
                    j->ok = FALSE;
                    op_outcome_free(o);
                    break;
                }
                if (parse_rpc_reply(op_line, &op_rep) && op_rep.ok) {
                    o->done = op_rep.done;
                    o->succeeded = op_rep.succeeded;
                    o->skipped = op_rep.skipped;
                    o->failed = op_rep.failed;
                    o->reason = g_strdup(op_rep.reason);
                    o->message = g_strdup(op_rep.message);
                } else {
                    o->gone = TRUE;
                }
                rpc_reply_clear(&op_rep);
                g_free(op_line);
                g_ptr_array_add(j->op_results, o);
            }
        }
    } else if (j->kind == JOB_APPLY) {
        j->ok = TRUE;
        if (g_strcmp0(j->action, "delete") == 0) {
            /* Preview in server-legal batches; every preview must succeed
             * before the confirmation, and a single overlong entry is refused
             * before any request is sent. */
            GArray *bounds = g_array_new(FALSE, FALSE, sizeof(guint));
            gboolean splittable = delete_split_batches(j->uris, bounds);
            gboolean valid = FALSE;
            guint64 placeholders = 0, local_files = 0, blocked = 0, dirs = 0;
            if (!splittable) {
                j->ok = FALSE;
                g_array_unref(bounds);
                g_idle_add(worker_complete_idle, j);
                return;
            }
            for (guint b = 0; b < bounds->len / 2; b++) {
                guint start = g_array_index(bounds, guint, b * 2);
                guint end = g_array_index(bounds, guint, b * 2 + 1);
                GString *preview = g_string_new("{\"v\":1,\"method\":\"delete_preview\",\"uris\":[");
                for (guint i = start; i < end; i++) {
                    if (i > start) g_string_append_c(preview, ',');
                    json_append_escaped(preview, g_ptr_array_index(j->uris, i));
                }
                g_string_append(preview, "]}\n");
                gchar *line = ipc_request_raw(preview->str);
                g_string_free(preview, TRUE);
                RpcReply rep;
                valid = parse_rpc_reply(line, &rep) && rep.ok;
                if (valid) {
                    placeholders += rep.placeholders;
                    local_files += rep.local_files;
                    blocked += rep.blocked;
                    dirs += rep.dirs;
                }
                rpc_reply_clear(&rep);
                g_free(line);
                if (!valid) break;
            }
            g_array_unref(bounds);
            gchar *zenity = g_find_program_in_path("zenity");
            gboolean confirmed = FALSE;
            if (valid && zenity) {
                gchar *body = g_strdup_printf(tr3(
                    "未下载 %" G_GUINT64_FORMAT "，本地文件 %" G_GUINT64_FORMAT "，受阻 %" G_GUINT64_FORMAT "，目录 %" G_GUINT64_FORMAT "\n\n未下载项无本地回收副本；删除同步到 NAS；目录恢复仅包含本地保存的子集",
                    "%" G_GUINT64_FORMAT " undownloaded, %" G_GUINT64_FORMAT " local files, %" G_GUINT64_FORMAT " blocked, %" G_GUINT64_FORMAT " directories\n\nUndownloaded items have no local trash copy; deletion syncs to NAS; directory recovery contains only the locally saved subset",
                    "未ダウンロード %" G_GUINT64_FORMAT "、ローカルファイル %" G_GUINT64_FORMAT "、不可 %" G_GUINT64_FORMAT "、フォルダー %" G_GUINT64_FORMAT "\n\n未ダウンロード項目のローカル復元用コピーはありません。削除は NAS に同期されます。フォルダーの復元はローカル保存済みの部分のみです"),
                    placeholders, local_files, blocked, dirs);
                gchar *title = g_strconcat("--title=", tr3("删除并同步到 NAS", "Delete and Sync to NAS", "削除して NAS に同期"), NULL);
                gchar *text = g_strconcat("--text=", body, NULL);
                gchar *argv[] = {zenity, "--question", "--no-markup", "--no-wrap", "--default-cancel", title, text, NULL};
                gint status = -1;
                confirmed = g_spawn_sync(NULL, argv, NULL, G_SPAWN_STDOUT_TO_DEV_NULL | G_SPAWN_STDERR_TO_DEV_NULL, NULL, NULL, NULL, NULL, &status, NULL) && g_spawn_check_wait_status(status, NULL);
                g_free(text); g_free(title); g_free(body);
            }
            g_free(zenity);
            if (!valid || !confirmed) { g_idle_add(worker_complete_idle, j); return; }
        }
        j->new_ops = g_array_new(FALSE, FALSE, sizeof(guint64));
        GArray *apply_bounds = g_array_new(FALSE, FALSE, sizeof(guint));
        guint apply_batches = 0;
        if (g_strcmp0(j->action, "delete") == 0) {
            if (!delete_split_batches(j->uris, apply_bounds)) {
                j->ok = FALSE;
                g_array_unref(apply_bounds);
                g_idle_add(worker_complete_idle, j);
                return;
            }
            apply_batches = apply_bounds->len / 2;
        } else {
            guint one[2] = {0, j->uris->len};
            g_array_append_vals(apply_bounds, one, 2);
            apply_batches = 1;
        }
        for (guint b = 0; b < apply_batches; b++) {
            guint start = g_array_index(apply_bounds, guint, b * 2);
            guint end = g_array_index(apply_bounds, guint, b * 2 + 1);
            GString *req = g_string_new("{\"v\":1,\"method\":\"apply\",\"action\":");
            json_append_escaped(req, j->action);
            g_string_append(req, ",\"uris\":[");
            for (guint k = start; k < end; k++) {
                if (k > start) g_string_append_c(req, ',');
                json_append_escaped(req, (const char *)g_ptr_array_index(j->uris, k));
            }
            g_string_append(req, "]}\n");
            gchar *line = ipc_request_raw(req->str);
            g_string_free(req, TRUE);
            RpcReply rep;
            if (!parse_rpc_reply(line, &rep) || !rep.ok) {
                j->ok = FALSE;
                rpc_reply_clear(&rep);
                g_free(line);
                break;
            }
            g_array_append_val(j->new_ops, rep.op_id);
            rpc_reply_clear(&rep);
            g_free(line);
        }
        g_array_unref(apply_bounds);
    } else if (j->kind == JOB_ACTIVATE) {
        gchar *line = ipc_request_raw("{\"v\":1,\"method\":\"activate\"}\n");
        RpcReply rep;
        j->ok = parse_rpc_reply(line, &rep) && rep.ok;
        rpc_reply_clear(&rep);
        g_free(line);
    }
    g_idle_add(worker_complete_idle, j);
}

static gboolean
flush_pending_cb(gpointer ud)
{
    FNSyncProvider *self = ud;
    self->flush_id = 0;
    if (self->busy || g_hash_table_size(self->pending) == 0)
        return G_SOURCE_REMOVE;
    self->busy = TRUE;

    WorkerJob *j = g_new0(WorkerJob, 1);
    j->kind = JOB_FLUSH;
    j->self = g_object_ref(self);
    j->uris = g_ptr_array_new_with_free_func(g_free);
    j->file_refs = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_object_unref);

    GHashTableIter iter;
    gpointer k, v;
    g_hash_table_iter_init(&iter, self->pending);
    guint count = 0;
    while (count < 128 && g_hash_table_iter_next(&iter, &k, &v)) {
        g_ptr_array_add(j->uris, g_strdup(k));
        g_hash_table_replace(j->file_refs, g_strdup(k), g_object_ref(v));
        g_hash_table_iter_remove(&iter);
        count++;
    }
    g_thread_pool_push(self->worker, j, NULL);
    return G_SOURCE_REMOVE;
}

static void
schedule_flush(FNSyncProvider *self)
{
    if (g_hash_table_size(self->pending) > 0 && !self->flush_id && !self->busy)
        self->flush_id = g_timeout_add(35, flush_pending_cb, self);
}

/* Runs while a tracked path is downloading or loading. The loading ring moves
 * one frame per tick, and every second tick queues the active paths for a
 * state request, so a ring fills and a finished load goes back to its state. */
static gboolean
activity_tick_cb(gpointer ud)
{
    FNSyncProvider *self = ud;
    const gboolean refresh = ++self->activity_tick % ACTIVITY_REFRESH_EVERY == 0;
    gboolean active = FALSE;
    GHashTableIter iter;
    gpointer k, v;
    g_hash_table_iter_init(&iter, self->states);
    while (g_hash_table_iter_next(&iter, &k, &v)) {
        EntryState *e = v;
        const gboolean loading = entry_is_loading(e);
        if (!entry_is_active(e))
            continue;
        WeakFile *wf = g_hash_table_lookup(self->files, k);
        GObject *obj = wf ? g_weak_ref_get(&wf->file) : NULL;
        if (!obj) {
            g_hash_table_remove(self->missed_since, k);
            g_hash_table_iter_remove(&iter);
            continue;
        }
        active = TRUE;
        if (loading) {
            e->frame = (e->frame + 1) % LOADING_FRAMES;
            nautilus_file_info_invalidate_extension_info((NautilusFileInfo *)obj);
        }
        if (refresh) {
            g_hash_table_replace(self->pending, g_strdup(k), obj);
        } else {
            g_object_unref(obj);
        }
    }
    if (!active) {
        self->activity_id = 0;
        return G_SOURCE_REMOVE;
    }
    if (refresh)
        schedule_flush(self);
    return G_SOURCE_CONTINUE;
}

static void
ensure_activity(FNSyncProvider *self)
{
    if (self->activity_id)
        return;
    GHashTableIter iter;
    gpointer v;
    g_hash_table_iter_init(&iter, self->states);
    while (g_hash_table_iter_next(&iter, NULL, &v)) {
        if (entry_is_active(v)) {
            self->activity_id = g_timeout_add(ACTIVITY_TICK_MS, activity_tick_cb, self);
            return;
        }
    }
}

static gboolean
poll_timer_cb(gpointer ud)
{
    FNSyncProvider *self = ud;
    /* Mount hiding must keep working with no tracked file, no download and
     * no open window, so its re-check comes before every early return. */
    if (self->places_authorised) places_request_refresh(self, FALSE);
    if (self->busy)
        return G_SOURCE_CONTINUE;

    GHashTableIter iter;
    gpointer k, v;
    g_hash_table_iter_init(&iter, self->files);
    while (g_hash_table_iter_next(&iter, &k, &v)) {
        WeakFile *wf = v;
        GObject *obj = g_weak_ref_get(&wf->file);
        if (!obj) {
            g_hash_table_remove(self->states, k);
            g_hash_table_remove(self->missed_since, k);
            g_hash_table_iter_remove(&iter);
        } else {
            g_object_unref(obj);
        }
    }
    if (g_hash_table_size(self->files) == 0 && g_hash_table_size(self->operations) == 0)
        return G_SOURCE_CONTINUE;

    self->busy = TRUE;
    WorkerJob *j = g_new0(WorkerJob, 1);
    j->kind = JOB_POLL;
    j->self = g_object_ref(self);
    j->ops = g_array_new(FALSE, FALSE, sizeof(guint64));
    g_hash_table_iter_init(&iter, self->operations);
    while (g_hash_table_iter_next(&iter, &k, &v)) {
        guint64 id = *(guint64 *)k;
        g_array_append_val(j->ops, id);
    }
    g_thread_pool_push(self->worker, j, NULL);
    return G_SOURCE_CONTINUE;
}

static gchar *
track_file(FNSyncProvider *self, NautilusFileInfo *file)
{
    gchar *uri = nautilus_file_info_get_uri(file);
    if (!uri || !g_str_has_prefix(uri, "file://")) {
        g_free(uri);
        return NULL;
    }
    WeakFile *existing = g_hash_table_lookup(self->files, uri);
    GObject *alive = existing ? g_weak_ref_get(&existing->file) : NULL;
    gboolean is_new = (alive == NULL);
    g_clear_object(&alive);

    WeakFile *wf = g_new0(WeakFile, 1);
    g_weak_ref_init(&wf->file, G_OBJECT(file));
    g_hash_table_replace(self->files, g_strdup(uri), wf);
    if (is_new) {
        g_hash_table_replace(self->pending, g_strdup(uri), g_object_ref(file));
        schedule_flush(self);
    }
    return uri;
}

/* -------------------------------------------------------------------------- */
/* NautilusInfoProvider                                                       */
/* -------------------------------------------------------------------------- */
static NautilusOperationResult
fnsync_update_file_info(NautilusInfoProvider     *provider,
                        NautilusFileInfo         *file,
                        GClosure                 *update_complete,
                        NautilusOperationHandle **handle)
{
    (void)update_complete;
    (void)handle;
    FNSyncProvider *self = (FNSyncProvider *)provider;
    gchar *uri = track_file(self, file);
    const EntryState *entry = uri ? g_hash_table_lookup(self->states, uri) : NULL;
    const char *st = entry ? entry->state : NULL;
    if (st && is_valid_emblem_state(st)) {
        gchar emblem[64];
        emblem_for_state(entry, emblem, sizeof(emblem));
        nautilus_file_info_add_emblem(file, emblem);
    }
    gchar *status_text = entry_status_text(entry);
    nautilus_file_info_add_string_attribute(file, "fnsync_status", status_text);
    g_free(status_text);
    g_free(uri);
    return NAUTILUS_OPERATION_COMPLETE;
}

static void
fnsync_cancel_update(NautilusInfoProvider *provider, NautilusOperationHandle *handle)
{
    (void)provider;
    (void)handle;
}

static void
fnsync_info_provider_iface_init(NautilusInfoProviderInterface *iface)
{
    iface->update_file_info = fnsync_update_file_info;
    iface->cancel_update = fnsync_cancel_update;
}

/* -------------------------------------------------------------------------- */
/* NautilusColumnProvider                                                     */
/* -------------------------------------------------------------------------- */
static GList *
fnsync_get_columns(NautilusColumnProvider *provider)
{
    (void)provider;
    NautilusColumn *col = nautilus_column_new(
        "FNSync::status",
        "fnsync_status",
        tr3("飞牛同步状态", "FNSync Status", "FNSync 状態"),
        tr3("飞牛同步按需文件的本地/云端同步状态",
            "Synchronization status for FNSync managed files",
            "FNSync 管理対象ファイルの同期状態"));
    return g_list_append(NULL, col);
}

static void
fnsync_column_provider_iface_init(NautilusColumnProviderInterface *iface)
{
    iface->get_columns = fnsync_get_columns;
}

/* -------------------------------------------------------------------------- */
/* NautilusMenuProvider (Branded Submenu with Status Summary & Icons)         */
/* -------------------------------------------------------------------------- */
typedef struct {
    FNSyncProvider *self;
    gchar          *action;
    GPtrArray      *targets;
} MenuActionData;

static void
menu_action_data_free(gpointer p)
{
    MenuActionData *d = p;
    if (!d) return;
    g_clear_object(&d->self);
    g_free(d->action);
    g_clear_pointer(&d->targets, g_ptr_array_unref);
    g_free(d);
}

static void
on_action_activate(NautilusMenuItem *item, gpointer user_data)
{
    (void)user_data;
    MenuActionData *d = g_object_get_data(G_OBJECT(item), "fnsync-action");
    if (!d || !d->self) return;
    WorkerJob *j = g_new0(WorkerJob, 1);
    j->self = g_object_ref(d->self);
    if (strcmp(d->action, "activate") == 0) {
        j->kind = JOB_ACTIVATE;
    } else {
        j->kind = JOB_APPLY;
        j->action = g_strdup(d->action);
        j->uris = g_ptr_array_ref(d->targets);
    }
    g_thread_pool_push(d->self->worker, j, NULL);
}

static void
append_action_item(NautilusMenu *menu, FNSyncProvider *self,
                   const char *name, const char *label, const char *tip,
                   const char *icon, const char *action, GPtrArray *targets)
{
    NautilusMenuItem *it = nautilus_menu_item_new(name, label, tip, icon);
    MenuActionData *d = g_new0(MenuActionData, 1);
    d->self = g_object_ref(self);
    d->action = g_strdup(action);
    d->targets = targets ? g_ptr_array_ref(targets) : NULL;
    g_object_set_data_full(G_OBJECT(it), "fnsync-action", d, menu_action_data_free);
    g_signal_connect(it, "activate", G_CALLBACK(on_action_activate), NULL);
    nautilus_menu_append_item(menu, it);
    g_object_unref(it);
}

static GPtrArray *
merge_targets(GPtrArray *files, GPtrArray *dirs)
{
    GPtrArray *out = g_ptr_array_new_with_free_func(g_free);
    for (guint i = 0; i < files->len; i++)
        g_ptr_array_add(out, g_strdup(g_ptr_array_index(files, i)));
    for (guint i = 0; i < dirs->len; i++)
        g_ptr_array_add(out, g_strdup(g_ptr_array_index(dirs, i)));
    return out;
}

static gboolean
places_has_dot_segments(const char *path)
{
    if (!path) return FALSE;
    const char *p = path;
    while (*p) {
        while (*p == '/') p++;
        if (!*p) break;
        const char *end = strchr(p, '/');
        gsize len = end ? (gsize)(end - p) : strlen(p);
        if ((len == 1 && p[0] == '.') || (len == 2 && p[0] == '.' && p[1] == '.'))
            return TRUE;
        p += len;
    }
    return FALSE;
}

/*
 * Resolve the real local folder for a file/directory viewed through the
 * `places-<key>` symlink hub. Returns NULL when the item is already at its
 * real path, is the hub root itself, or is not an owned symlink inside the hub.
 * Never stats or traverses FUSE targets on the main thread.
 */
static gchar *
places_real_folder_for_file(NautilusFileInfo *file, const EntryState *entry)
{
    if (!file) return NULL;
    gchar *uri = nautilus_file_info_get_uri(file);
    if (!uri || !g_str_has_prefix(uri, "file://")) {
        g_free(uri);
        return NULL;
    }
    GFile *gf = g_file_new_for_uri(uri);
    g_free(uri);
    if (!gf) return NULL;
    gchar *local = g_file_is_native(gf) ? g_file_get_path(gf) : NULL;
    g_object_unref(gf);
    if (!local || local[0] != '/') {
        g_free(local);
        return NULL;
    }

    gchar *hub = fnsync_places_hub_dir();
    if (!hub) {
        g_free(local);
        return NULL;
    }
    gsize hub_len = strlen(hub);
    while (hub_len > 1 && hub[hub_len - 1] == '/')
        hub[--hub_len] = '\0';

    if (!g_str_has_prefix(local, hub) || local[hub_len] != '/' || local[hub_len + 1] == '\0') {
        g_free(hub);
        g_free(local);
        return NULL;
    }

    if (entry && entry->root && entry->root[0] == '/') {
        gchar *target = (entry->rel_path && entry->rel_path[0])
            ? g_build_filename(entry->root, entry->rel_path, NULL)
            : g_strdup(entry->root);
        if (!entry->directory) {
            gchar *dir = g_path_get_dirname(target);
            g_free(target);
            target = dir;
        }
        g_free(hub);
        g_free(local);
        return target;
    }

    const char *after = local + hub_len + 1;
    const char *slash = strchr(after, '/');
    gchar *link_name = slash ? g_strndup(after, (gsize)(slash - after)) : g_strdup(after);
    const char *rest = slash ? slash + 1 : "";
    while (*rest == '/') rest++;

    gchar *result = NULL;
    if (link_name[0] != '\0' && strcmp(link_name, ".") != 0 && strcmp(link_name, "..") != 0
        && !places_has_dot_segments(rest)) {
        gchar *link_path = g_build_filename(hub, link_name, NULL);
        gchar *link_target = g_file_read_link(link_path, NULL);
        g_free(link_path);
        if (link_target && link_target[0] == '/' && !places_has_dot_segments(link_target)) {
            gchar *target = rest[0]
                ? g_build_filename(link_target, rest, NULL)
                : g_strdup(link_target);
            if (rest[0] && !nautilus_file_info_is_directory(file)) {
                gchar *dir = g_path_get_dirname(target);
                g_free(target);
                target = dir;
            }
            result = target;
        }
        g_free(link_target);
    }

    g_free(link_name);
    g_free(hub);
    g_free(local);
    return result;
}

static void
on_open_real_folder_activate(NautilusMenuItem *item, gpointer user_data)
{
    (void)user_data;
    const char *dir = g_object_get_data(G_OBJECT(item), "fnsync-real-dir");
    if (!dir || dir[0] != '/') return;
    GFile *f = g_file_new_for_path(dir);
    if (!f) return;
    gchar *uri = g_file_get_uri(f);
    g_object_unref(f);
    if (uri) {
        g_app_info_launch_default_for_uri_async(uri, NULL, NULL, NULL, NULL);
        g_free(uri);
    }
}

static NautilusMenuItem *
make_open_real_folder_item(gchar *real_dir)
{
    gchar *tip = g_strdup_printf(
        tr3("在 %s 中打开", "Open in %s", "%s で開く"), real_dir);
    NautilusMenuItem *item = nautilus_menu_item_new(
        "FNSync::OpenRealFolder",
        tr3("在真实目录中打开", "Open in Real Folder", "実際のフォルダーで開く"),
        tip,
        "folder-open-symbolic");
    g_free(tip);
    g_object_set_data_full(G_OBJECT(item), "fnsync-real-dir", real_dir, g_free);
    g_signal_connect(item, "activate", G_CALLBACK(on_open_real_folder_activate), NULL);
    return item;
}

static GList *
build_menu_for_files(FNSyncProvider *self, GList *files)
{
    if (!files) return NULL;

    GPtrArray *entries = g_ptr_array_new(); /* borrowed EntryState* */
    GHashTable *seen = g_hash_table_new(g_str_hash, g_str_equal);
    gboolean all_managed = TRUE;

    for (GList *l = files; l; l = l->next) {
        gchar *uri = track_file(self, (NautilusFileInfo *)l->data);
        EntryState *entry = uri ? g_hash_table_lookup(self->states, uri) : NULL;
        if (!entry || !entry->state) {
            g_free(uri);
            all_managed = FALSE;
            break;
        }
        if (!g_hash_table_contains(seen, entry->uri)) {
            g_hash_table_add(seen, entry->uri);
            g_ptr_array_add(entries, entry);
        }
        g_free(uri);
    }
    g_hash_table_unref(seen);

    NautilusMenuItem *open_real = NULL;
    if (!files->next) {
        const EntryState *single_entry = (all_managed && entries->len == 1)
            ? g_ptr_array_index(entries, 0)
            : NULL;
        gchar *real_dir = places_real_folder_for_file((NautilusFileInfo *)files->data, single_entry);
        if (real_dir)
            open_real = make_open_real_folder_item(real_dir);
    }

    if (!all_managed || entries->len == 0) {
        g_ptr_array_unref(entries);
        return open_real ? g_list_append(NULL, open_real) : NULL;
    }

    GPtrArray *dirs = g_ptr_array_new();
    GPtrArray *download = g_ptr_array_new();
    GPtrArray *evict = g_ptr_array_new();
    GPtrArray *pin = g_ptr_array_new();
    GPtrArray *unpin = g_ptr_array_new();
    GPtrArray *delete = g_ptr_array_new_with_free_func(g_free);
    GHashTable *counts = g_hash_table_new_full(g_str_hash, g_str_equal, NULL, g_free);

    for (guint i = 0; i < entries->len; i++) {
        EntryState *e = g_ptr_array_index(entries, i);
        guint *cnt = g_hash_table_lookup(counts, e->state);
        if (!cnt) {
            cnt = g_new0(guint, 1);
            g_hash_table_replace(counts, e->state, cnt);
        }
        (*cnt)++;
        if (e->delete_allowed && e->rel_path && e->rel_path[0]) g_ptr_array_add(delete, g_strdup(e->uri));
        if (e->directory) {
            g_ptr_array_add(dirs, e->uri);
        } else {
            if (strcmp(e->state, "online") == 0 || strcmp(e->state, "waiting") == 0 ||
                strcmp(e->state, "loading") == 0)
                g_ptr_array_add(download, e->uri);
            if (strcmp(e->state, "cached") == 0 && !e->pinned)
                g_ptr_array_add(evict, e->uri);
            if (!e->pinned)
                g_ptr_array_add(pin, e->uri);
            else
                g_ptr_array_add(unpin, e->uri);
        }
    }

    gboolean has_any_action = (download->len + evict->len + pin->len + unpin->len + dirs->len + delete->len) > 0;
    if (!has_any_action) {
        g_hash_table_unref(counts);
        g_ptr_array_unref(dirs);
        g_ptr_array_unref(download);
        g_ptr_array_unref(evict);
        g_ptr_array_unref(pin);
        g_ptr_array_unref(unpin);
        g_ptr_array_unref(delete);
        g_ptr_array_unref(entries);
        return open_real ? g_list_append(NULL, open_real) : NULL;
    }

    const char *brand = tr3("飞牛同步", "FNSync", "FNSync");
    gchar *top_label = NULL;
    gchar *summary_line = NULL;
    gchar *status_icon = NULL;

    if (entries->len == 1) {
        EntryState *only = g_ptr_array_index(entries, 0);
        gchar *st_text = entry_status_text(only);
        top_label = only->directory ? g_strdup(brand)
                                    : g_strdup_printf("%s · %s", brand, st_text);
        summary_line = g_strdup_printf(tr3("状态：%s", "Status: %s", "状態：%s"), st_text);
        g_free(st_text);
        if (is_valid_emblem_state(only->state)) {
            /* A menu icon does not move: show the loading ring at its first frame. */
            EntryState still = *only;
            gchar emblem[64];
            still.frame = 0;
            emblem_for_state(&still, emblem, sizeof(emblem));
            status_icon = g_strdup(emblem);
        } else {
            status_icon = g_strdup("fnsync");
        }
    } else {
        top_label = g_strdup_printf(
            tr3("%s（已选 %u 项）", "%s (%u selected)", "%s（%u 件選択）"),
            brand, entries->len);
        GString *parts = g_string_new(NULL);
        GHashTableIter ci;
        gpointer ck, cv;
        g_hash_table_iter_init(&ci, counts);
        while (g_hash_table_iter_next(&ci, &ck, &cv)) {
            if (parts->len > 0) g_string_append(parts, " / ");
            g_string_append_printf(parts, "%s %u", state_label((const char *)ck), *(guint *)cv);
        }
        summary_line = g_strdup_printf(
            tr3("已选 %u 项：%s", "%u items: %s", "%u 件選択：%s"),
            entries->len, parts->str);
        g_string_free(parts, TRUE);
        status_icon = g_strdup("fnsync");
    }

    NautilusMenuItem *root = nautilus_menu_item_new(
        "FNSync::Root",
        top_label,
        tr3("管理飞牛同步按需云文件与本地缓存",
            "Manage FNSync on-demand cloud files and local cache",
            "FNSync オンデマンドファイルとローカルキャッシュを管理"),
        "fnsync");
    NautilusMenu *sub = nautilus_menu_new();

    NautilusMenuItem *hdr = nautilus_menu_item_new(
        "FNSync::StatusHeader", summary_line, summary_line, status_icon);
    g_object_set(hdr, "sensitive", FALSE, NULL);
    nautilus_menu_append_item(sub, hdr);
    g_object_unref(hdr);

    if (download->len > 0 || dirs->len > 0) {
        GPtrArray *t = merge_targets(download, dirs);
        append_action_item(sub, self, "FNSync::hydrate",
            tr3("下载到本机", "Download to This Device", "このデバイスにダウンロード"),
            tr3("立即下载选中文件的完整内容到本地缓存",
                "Download full content of selected cloud placeholders now",
                "選択したクラウドファイルをローカルキャッシュにダウンロード"),
            "fnsync-cached", "hydrate", t);
        g_ptr_array_unref(t);
    }
    if (evict->len > 0 || dirs->len > 0) {
        GPtrArray *t = merge_targets(evict, dirs);
        append_action_item(sub, self, "FNSync::evict",
            tr3("释放本地空间", "Free Up Local Space", "ローカル容量を解放"),
            tr3("移除本地缓存内容，仅保留云端按需占位符",
                "Remove local cached content and keep a cloud placeholder",
                "ローカルデータを削除してクラウドプレースホルダーのみ残す"),
            "fnsync-online", "evict", t);
        g_ptr_array_unref(t);
    }
    if (pin->len > 0 || dirs->len > 0) {
        GPtrArray *t = merge_targets(pin, dirs);
        append_action_item(sub, self, "FNSync::pin",
            tr3("始终保留在本机", "Always Keep on This Device", "常にこのデバイスに保持"),
            tr3("下载并固定本地副本，不会被自动回收空间",
                "Download and pin locally so cache cleanup will not evict it",
                "ダウンロードして固定し、自動容量解放の対象外にする"),
            "fnsync-pinned", "pin", t);
        g_ptr_array_unref(t);
    }
    if (unpin->len > 0 || dirs->len > 0) {
        GPtrArray *t = merge_targets(unpin, dirs);
        append_action_item(sub, self, "FNSync::unpin",
            tr3("取消固定（允许自动释放）", "Unpin (Allow Auto-Free)", "固定を解除（自動解放を許可）"),
            tr3("取消固定，允许空间不足或闲置时自动释放本地缓存",
                "Allow automatic eviction when cache space is needed",
                "固定を解除し、必要に応じて自動解放できるようにする"),
            "fnsync-online", "unpin", t);
        g_ptr_array_unref(t);
    }

    if (delete->len > 0)
        append_action_item(sub, self, "FNSync::delete",
            tr3("删除并同步到 NAS", "Delete and Sync to NAS", "削除して NAS に同期"),
            tr3("先确认，再删除选中项及目录树", "Confirm deletion of selected files and trees", "選択ファイルとツリーの削除を確認"),
            "fnsync", "delete", delete);

    append_action_item(sub, self, "FNSync::OpenApp",
        tr3("打开飞牛同步", "Open FNSync", "FNSync を開く"),
        tr3("切换到飞牛同步主界面查看任务与日志",
            "Bring up the FNSync desktop window",
            "FNSync デスクトップウィンドウを表示"),
        "fnsync", "activate", NULL);

    nautilus_menu_item_set_submenu(root, sub);
    g_object_unref(sub);

    g_free(top_label);
    g_free(summary_line);
    g_free(status_icon);
    g_hash_table_unref(counts);
    g_ptr_array_unref(dirs);
    g_ptr_array_unref(download);
    g_ptr_array_unref(evict);
    g_ptr_array_unref(pin);
    g_ptr_array_unref(unpin);
    g_ptr_array_unref(delete);
    g_ptr_array_unref(entries);

    GList *out = NULL;
    if (open_real)
        out = g_list_append(out, open_real);
    out = g_list_append(out, root);
    return out;
}

static GList *
fnsync_get_file_items(NautilusMenuProvider *provider, GList *files)
{
    return build_menu_for_files((FNSyncProvider *)provider, files);
}

static GList *
fnsync_get_background_items(NautilusMenuProvider *provider, NautilusFileInfo *current_folder)
{
    if (!current_folder) return NULL;
    GList list = { .data = current_folder, .next = NULL, .prev = NULL };
    return build_menu_for_files((FNSyncProvider *)provider, &list);
}

static void
fnsync_menu_provider_iface_init(NautilusMenuProviderInterface *iface)
{
    iface->get_file_items = fnsync_get_file_items;
    iface->get_background_items = fnsync_get_background_items;
}

/* -------------------------------------------------------------------------- */
/* NautilusPropertiesModelProvider (Native Libadwaita Properties Section)     */
/* -------------------------------------------------------------------------- */
static void
append_prop(GListStore *store, const char *name, const char *value)
{
    if (!value || !value[0]) return;
    NautilusPropertiesItem *it = nautilus_properties_item_new(name, value);
    g_list_store_append(store, it);
    g_object_unref(it);
}

static GList *
fnsync_get_models(NautilusPropertiesModelProvider *provider, GList *files)
{
    if (!files || files->next != NULL)
        return NULL;
    FNSyncProvider *self = (FNSyncProvider *)provider;
    gchar *uri = track_file(self, (NautilusFileInfo *)files->data);
    if (!uri) return NULL;

    EntryState *owned = NULL;
    const EntryState *entry = g_hash_table_lookup(self->states, uri);
    if (!entry) {
        GPtrArray *q = g_ptr_array_new();
        g_ptr_array_add(q, uri);
        GPtrArray *items = NULL;
        if (ipc_query_status(q, &items) && items && items->len > 0) {
            EntryState *first = g_ptr_array_index(items, 0);
            if (first && first->state) {
                owned = entry_state_copy(first);
                entry = owned;
            }
        }
        g_clear_pointer(&items, g_ptr_array_unref);
        g_ptr_array_unref(q);
    }
    g_free(uri);

    if (!entry || !entry->state) {
        entry_state_free(owned);
        return NULL;
    }

    GListStore *store = g_list_store_new(NAUTILUS_TYPE_PROPERTIES_ITEM);
    gchar *status_text = entry_status_text(entry);
    append_prop(store, tr3("同步状态", "Sync Status", "同期状態"), status_text);
    g_free(status_text);
    gint progress = entry_download_percent(entry);
    if (progress >= 0) {
        gchar *percent = g_strdup_printf("%d%%", progress);
        append_prop(store, tr3("传输进度", "Transfer Progress", "転送進捗"), percent);
        g_free(percent);
    }
    append_prop(store, tr3("项目类型", "Item Type", "種類"),
                entry->directory ? tr3("同步文件夹", "Synced Folder", "同期フォルダー")
                                 : tr3("云同步文件", "Synced File", "同期ファイル"));
    append_prop(store, tr3("存储策略", "Storage Policy", "保存ポリシー"),
                entry->pinned ? tr3("始终保留在本机", "Always keep on this device", "常にこのデバイスに保持")
                              : tr3("按需自动管理", "On-demand (auto-reclaimable)", "オンデマンド自動管理"));
    if (!entry->directory && entry->has_size) {
        gchar *sz = format_bytes(entry->size);
        append_prop(store, tr3("云端大小", "File Size", "ファイルサイズ"), sz);
        g_free(sz);
    }
    if (entry->root && entry->root[0])
        append_prop(store, tr3("同步根目录", "Sync Root", "同期ルート"), entry->root);
    if (entry->rel_path && entry->rel_path[0])
        append_prop(store, tr3("相对路径", "Relative Path", "相対パス"), entry->rel_path);

    NautilusPropertiesModel *model = nautilus_properties_model_new(
        tr3("飞牛同步", "FNSync", "FNSync"), G_LIST_MODEL(store));
    g_object_unref(store);
    entry_state_free(owned);
    return g_list_append(NULL, model);
}

static void
fnsync_properties_provider_iface_init(NautilusPropertiesModelProviderInterface *iface)
{
    iface->get_models = fnsync_get_models;
}

/* -------------------------------------------------------------------------- */
/* GObject Lifecycle & Module Entry Points                                    */
/* -------------------------------------------------------------------------- */
static void
fnsync_provider_finalize(GObject *obj)
{
    FNSyncProvider *self = (FNSyncProvider *)obj;
    if (self->sub_ctx) {
        g_atomic_int_set(&self->sub_ctx->stop_flag, 1);
        g_clear_pointer(&self->sub_ctx, sub_context_unref);
    }
    if (self->flush_id) g_source_remove(self->flush_id);
    if (self->poll_id)  g_source_remove(self->poll_id);
    if (self->activity_id) g_source_remove(self->activity_id);
    /* Return every owned shadow count and disconnect the monitor. */
    places_stop(self, TRUE);
    g_clear_pointer(&self->hidden, places_owned_free);
    g_clear_pointer(&self->places_allowed, places_set_free);
    if (self->worker)   g_thread_pool_free(self->worker, TRUE, FALSE);
    g_clear_pointer(&self->revision, g_free);
    g_clear_pointer(&self->files, g_hash_table_unref);
    g_clear_pointer(&self->states, g_hash_table_unref);
    g_clear_pointer(&self->missed_since, g_hash_table_unref);
    g_clear_pointer(&self->pending, g_hash_table_unref);
    g_clear_pointer(&self->operations, g_hash_table_unref);
    G_OBJECT_CLASS(fnsync_provider_parent_class)->finalize(obj);
}

static void
fnsync_provider_class_init(FNSyncProviderClass *klass)
{
    G_OBJECT_CLASS(klass)->finalize = fnsync_provider_finalize;
}

static void
fnsync_provider_init(FNSyncProvider *self)
{
    self->files = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, weak_file_free);
    self->states = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, entry_state_free);
    self->missed_since = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_free);
    self->pending = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_object_unref);
    self->operations = g_hash_table_new_full(g_int64_hash, g_int64_equal, g_free, NULL);
    self->worker = g_thread_pool_new(worker_run, NULL, 1, FALSE, NULL);
    self->sub_ctx = sub_context_new(G_OBJECT(self));
    GThread *t = g_thread_new("fnsync-nautilus-sub", subscriber_thread, sub_context_ref(self->sub_ctx));
    g_thread_unref(t);
    self->poll_id = g_timeout_add_seconds(2, poll_timer_cb, self);
    self->hidden = places_owned_new();
    self->places_allowed = places_set_new();

}

static GType provider_types[1];

void
nautilus_module_initialize(GTypeModule *module)
{
    (void)module;
    provider_types[0] = fnsync_provider_get_type();
}

void
nautilus_module_shutdown(void)
{
}

void
nautilus_module_list_types(const GType **types, int *num_types)
{
    *types = provider_types;
    *num_types = 1;
}
