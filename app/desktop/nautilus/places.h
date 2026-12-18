/* SPDX-License-Identifier: GPL-3.0-only
 *
 * Owned GMount hiding for the FNSync file-manager grouping feature.
 *
 * Every object in this file is static and header-only so the single-file
 * extension build, its sanitizer test build and the packaged build all share
 * exactly one implementation. Nothing here calls into FUSE: the decision is
 * made from the IPC reply and from this process's own mountinfo.
 */
#ifndef FNSYNC_NAUTILUS_PLACES_H
#define FNSYNC_NAUTILUS_PLACES_H

#include <gio/gio.h>
#include <glib.h>
#include <string.h>

/* Upper bound for one reply line; the daemon limits subscriptions to 64 KiB. */
#define PLACES_MAX_LINE (64 * 1024)

typedef struct {
    gchar  *root;      /* absolute local path */
    guint64 mount_id;  /* kernel mount ID */
    gboolean has_id;
} PlacesCandidate;

static void
places_candidate_free(gpointer p)
{
    PlacesCandidate *c = p;
    if (!c) return;
    g_free(c->root);
    g_free(c);
}

static PlacesCandidate *
places_candidate_copy(const PlacesCandidate *src)
{
    PlacesCandidate *c = g_new0(PlacesCandidate, 1);
    c->root = g_strdup(src->root);
    c->mount_id = src->mount_id;
    c->has_id = src->has_id;
    return c;
}

static void
places_set_free(GPtrArray *set)
{
    if (set) g_ptr_array_free(set, TRUE);
}

static GPtrArray *
places_set_new(void)
{
    return g_ptr_array_new_with_free_func(places_candidate_free);
}




/*
 * The bookkeeping for one GObject. Calls fail when the loop root is not an
 * absolute local path, so a remote or relative object can never be owned.
 */
typedef struct {
    GHashTable *owned; /* GMount* -> GMount* (strong reference held) */
} PlacesOwned;

static PlacesOwned *
places_owned_new(void)
{
    PlacesOwned *o = g_new0(PlacesOwned, 1);
    o->owned = g_hash_table_new_full(g_direct_hash, g_direct_equal,
                                     (GDestroyNotify) g_object_unref, NULL);
    return o;
}

/* Every owned count, for diagnostics and the cross-process test. */
G_GNUC_UNUSED static guint
places_owned_size(PlacesOwned *o)
{
    return o ? g_hash_table_size(o->owned) : 0;
}

static void
places_owned_free(PlacesOwned *o)
{
    if (!o) return;
    /* Every count must be returned before the references are dropped. */
    GHashTableIter iter;
    gpointer key;
    g_hash_table_iter_init(&iter, o->owned);
    while (g_hash_table_iter_next(&iter, &key, NULL)) {
        g_mount_unshadow(G_MOUNT(key));
    }
    g_hash_table_unref(o->owned);
    g_free(o);
}

/*
 * Add or remove exactly one owned shadow count.
 *
 * Returns TRUE only for a real state change, so the caller emits one
 * notification per transition and never loops on its own signals.
 */
static gboolean
places_set_hidden(PlacesOwned *o, GMount *mount, gboolean want)
{
    gboolean owned = g_hash_table_contains(o->owned, mount);
    if (owned == want) return FALSE;
    if (want) {
        g_object_ref(mount);
        g_hash_table_add(o->owned, mount);
        g_mount_shadow(mount);
    } else {
        g_mount_unshadow(mount);
        g_hash_table_remove(o->owned, mount);
    }
    return TRUE;
}


/* Strip one layer of JSON string escaping for the two fields we read. */
static gchar *
places_unescape(const gchar *start, gsize len)
{
    GString *out = g_string_sized_new(len);
    for (gsize i = 0; i < len; i++) {
        gchar c = start[i];
        if (c != '\\' || i + 1 >= len) {
            g_string_append_c(out, c);
            continue;
        }
        gchar n = start[++i];
        switch (n) {
        case 'n': g_string_append_c(out, '\n'); break;
        case 't': g_string_append_c(out, '\t'); break;
        case 'r': g_string_append_c(out, '\r'); break;
        case 'b': g_string_append_c(out, '\b'); break;
        case 'f': g_string_append_c(out, '\f'); break;
        case 'u': {
            if (i + 4 >= len) goto fail;
            gchar hex[5] = { start[i+1], start[i+2], start[i+3], start[i+4], 0 };
            for (int k = 0; k < 4; k++) {
                if (!g_ascii_isxdigit(hex[k])) goto fail;
            }
            gunichar cp = (gunichar) g_ascii_strtoull(hex, NULL, 16);
            if (cp == 0) goto fail;
            /* A UTF-16 surrogate pair continues into the next \u escape. */
            if (cp >= 0xD800 && cp <= 0xDBFF && i + 10 < len &&
                start[i+5] == '\\' && start[i+6] == 'u') {
                gchar hex2[5] = { start[i+7], start[i+8], start[i+9], start[i+10], 0 };
                gunichar low = (gunichar) g_ascii_strtoull(hex2, NULL, 16);
                if (low >= 0xDC00 && low <= 0xDFFF) {
                    cp = 0x10000 + ((cp - 0xD800) << 10) + (low - 0xDC00);
                    i += 6;
                }
            }
            i += 4;
            if (!g_unichar_validate(cp) || (cp >= 0xD800 && cp <= 0xDFFF)) goto fail;
            gchar utf8[8];
            int written = g_unichar_to_utf8(cp, utf8);
            if (written <= 0) goto fail;
            g_string_append_len(out, utf8, written);
            break;
        }
        case '"': case '\\': case '/': g_string_append_c(out, n); break;
        default: goto fail;
        }
    }
    return g_string_free(out, FALSE);
fail:
    g_string_free(out, TRUE);
    return NULL;
}

/* Read one JSON string at `*p`; returns a newly allocated value or NULL. */
static gchar *
places_read_string(const gchar **p)
{
    const gchar *s = *p;
    if (*s != '"') return NULL;
    const gchar *start = ++s;
    while (*s && *s != '"') {
        if (*s == '\\') {
            if (!s[1]) return NULL;
            s += 2;
            continue;
        }
        if ((guchar) *s < 0x20) return NULL;
        s++;
    }
    if (*s != '"') return NULL;
    gchar *value = places_unescape(start, (gsize)(s - start));
    *p = s + 1;
    return value;
}

static void
places_skip_ws(const gchar **p)
{
    while (**p == ' ' || **p == '\t' || **p == '\n' || **p == '\r') (*p)++;
}

/*
 * Parse one `places_mounts` array of `{root, mount_id}` objects.
 *
 * The whole frame must be well formed: trailing garbage, duplicate keys,
 * non-integer or out-of-range IDs and non-object entries are rejected, so a
 * partial or ambiguous reply can never authorise hiding.
 */
static GPtrArray *
places_parse_mounts(const gchar *p)
{
    GPtrArray *out = places_set_new();
    if (*p != '[') goto fail;
    p++;
    places_skip_ws(&p);
    if (*p == ']') {
        p++;
        goto tail;
    }
    for (;;) {
        places_skip_ws(&p);
        if (*p != '{') goto fail;
        p++;
        PlacesCandidate *c = g_new0(PlacesCandidate, 1);
        gboolean seen_root = FALSE, seen_id = FALSE;
        for (;;) {
            places_skip_ws(&p);
            gchar *key = places_read_string(&p);
            if (!key) { places_candidate_free(c); goto fail; }
            gboolean has_key = TRUE;
            places_skip_ws(&p);
            if (*p != ':') { g_free(key); places_candidate_free(c); goto fail; }
            p++;
            places_skip_ws(&p);
            if (strcmp(key, "root") == 0 && !seen_root) {
                seen_root = TRUE;
                c->root = places_read_string(&p);
                if (!c->root || c->root[0] != '/') has_key = FALSE;
            } else if (strcmp(key, "mount_id") == 0 && !seen_id) {
                seen_id = TRUE;
                guint64 id = 0;
                gboolean digits = *p >= '0' && *p <= '9';
                while (*p >= '0' && *p <= '9') {
                    if (id > (G_MAXUINT64 - 9) / 10) digits = FALSE;
                    id = id * 10 + (guint64)(*p - '0');
                    p++;
                }
                /* A fraction or exponent is not a mount ID. */
                if (*p == '.' || *p == 'e' || *p == 'E') digits = FALSE;
                if (!digits || id == 0) has_key = FALSE;
                c->mount_id = id;
                c->has_id = TRUE;
            } else {
                /* Unknown or repeated key: the frame is ambiguous. */
                has_key = FALSE;
            }
            g_free(key);
            if (!has_key) { places_candidate_free(c); goto fail; }
            places_skip_ws(&p);
            if (*p == ',') { p++; continue; }
            if (*p == '}') { p++; break; }
            places_candidate_free(c);
            goto fail;
        }
        if (!seen_root || !seen_id) {
            places_candidate_free(c);
            goto fail;
        }
        g_ptr_array_add(out, c);
        places_skip_ws(&p);
        if (*p == ',') { p++; continue; }
        if (*p == ']') { p++; break; }
        goto fail;
    }
tail:
    /* Anything after the closing bracket makes the reply ambiguous: the
     * caller decides whether trailing text is acceptable. */
    return out;
fail:
    places_set_free(out);
    return NULL;
}

/* Validate every skipped value, including unknown nested fields. */
static gboolean places_skip_value_depth(const gchar **pp, guint depth)
{
    if (depth > 64) return FALSE;
    places_skip_ws(pp);
    const gchar *p = *pp;
    if (*p == '"') {
        gchar *value = places_read_string(&p);
        if (!value) return FALSE;
        g_free(value); *pp = p; return TRUE;
    }
    if (*p == '{' || *p == '[') {
        gboolean object = *p == '{';
        gchar close = object ? '}' : ']';
        p++; places_skip_ws(&p);
        if (*p == close) { *pp = p + 1; return TRUE; }
        for (;;) {
            if (object) {
                gchar *key = places_read_string(&p);
                if (!key) return FALSE;
                g_free(key); places_skip_ws(&p);
                if (*p++ != ':') return FALSE;
            }
            if (!places_skip_value_depth(&p, depth + 1)) return FALSE;
            places_skip_ws(&p);
            if (*p == close) { *pp = p + 1; return TRUE; }
            if (*p++ != ',') return FALSE;
            places_skip_ws(&p);
        }
    }
    if (g_str_has_prefix(p, "true")) p += 4;
    else if (g_str_has_prefix(p, "false")) p += 5;
    else if (g_str_has_prefix(p, "null")) p += 4;
    else {
        if (*p == '-') p++;
        if (*p == '0') p++;
        else {
            if (*p < '1' || *p > '9') return FALSE;
            while (g_ascii_isdigit(*p)) p++;
        }
        if (*p == '.') {
            p++; if (!g_ascii_isdigit(*p)) return FALSE;
            while (g_ascii_isdigit(*p)) p++;
        }
        if (*p == 'e' || *p == 'E') {
            p++; if (*p == '+' || *p == '-') p++;
            if (!g_ascii_isdigit(*p)) return FALSE;
            while (g_ascii_isdigit(*p)) p++;
        }
    }
    if (*p && !strchr(",}] \t\r\n", *p)) return FALSE;
    *pp = p; return TRUE;
}
static gboolean places_skip_value(const gchar **p) { return places_skip_value_depth(p, 0); }

/* ACKs and list replies require ok:true. Change events have no ok field. */
static gboolean
places_parse_frame(const gchar *line, gboolean *places, GPtrArray **mounts)
{
    *places = FALSE;
    if (mounts) *mounts = NULL;
    if (!line || strlen(line) > 1024 * 1024 || !g_utf8_validate(line, -1, NULL)) return FALSE;
    GPtrArray *list = NULL;
    gboolean seen_places = FALSE, seen_ok = FALSE, seen_mounts = FALSE, seen_version = FALSE;
    gboolean hidden = FALSE, ok = FALSE, failed = FALSE, event = FALSE;
    const gchar *p = line;
    places_skip_ws(&p);
    if (*p != '{') return FALSE;
    p++;
    places_skip_ws(&p);
    if (*p == '}') return FALSE;
    GHashTable *keys = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
    for (;;) {
        places_skip_ws(&p);
        gchar *key = places_read_string(&p);
        if (!key) { failed = TRUE; break; }
        if (g_hash_table_contains(keys, key)) { g_free(key); failed = TRUE; break; }
        g_hash_table_add(keys, g_strdup(key));
        places_skip_ws(&p);
        if (*p != ':') { g_free(key); failed = TRUE; break; }
        p++;
        places_skip_ws(&p);
        gboolean known = !strcmp(key, "places") || !strcmp(key, "ok") ||
            !strcmp(key, "places_mounts") || !strcmp(key, "v");
        if (known && (
                (strcmp(key, "places") == 0 && seen_places) ||
                (strcmp(key, "ok") == 0 && seen_ok) ||
                (strcmp(key, "places_mounts") == 0 && seen_mounts) ||
                (strcmp(key, "v") == 0 && seen_version))) {
            /* A repeated known key makes the frame ambiguous. */
            failed = TRUE;
        } else if (strcmp(key, "places") == 0) {
            seen_places = TRUE;
            if (g_str_has_prefix(p, "true")) { hidden = TRUE; p += 4; }
            else if (g_str_has_prefix(p, "false")) { hidden = FALSE; p += 5; }
            else failed = TRUE;
        } else if (strcmp(key, "ok") == 0) {
            seen_ok = TRUE;
            if (g_str_has_prefix(p, "true")) { ok = TRUE; p += 4; }
            else if (g_str_has_prefix(p, "false")) { ok = FALSE; p += 5; }
            else failed = TRUE;
        } else if (strcmp(key, "places_mounts") == 0) {
            seen_mounts = TRUE;
            list = places_parse_mounts(p);
            if (!list) failed = TRUE;
            else if (!places_skip_value(&p)) failed = TRUE;
        } else if (strcmp(key, "v") == 0) {
            seen_version = TRUE;
            if (*p != '1') failed = TRUE;
            else {
                p++;
                if ((*p >= '0' && *p <= '9') || *p == '.' || *p == 'e' || *p == 'E')
                    failed = TRUE;
            }
        } else if (strcmp(key, "event") == 0) {
            gchar *value = places_read_string(&p);
            event = value && strcmp(value, "changes") == 0;
            if (!event) failed = TRUE;
            g_free(value);
        } else if (!places_skip_value(&p)) {
            failed = TRUE;
        }
        g_free(key);
        if (failed) break;
        places_skip_ws(&p);
        if (*p == ',') { p++; continue; }
        if (*p == '}') { p++; break; }
        failed = TRUE;
        break;
    }
    if (!failed) {
        places_skip_ws(&p);
        if (*p != '\0') failed = TRUE;
    }
    /* A false authorisation may not carry a non-empty list. */
    if (!failed && list && !hidden && list->len > 0) failed = TRUE;
    /* Only a frame that states its authorisation explicitly may be acted on:
     * the acknowledgement carries `ok`, later events may omit it. */
    if (!failed && !seen_places) failed = TRUE;
    if (!failed && (!seen_version || (seen_ok ? !ok : !event))) failed = TRUE;
    g_hash_table_unref(keys);
    if (failed) {
        places_set_free(list);
        return FALSE;
    }
    *places = hidden;
    if (mounts) *mounts = list; else places_set_free(list);
    return TRUE;
}

#endif /* FNSYNC_NAUTILUS_PLACES_H */
