/* SPDX-License-Identifier: GPL-3.0-only
 * Exercise the native extension's real IPC error paths without a desktop.
 */
#define SUBSCRIBER_POLL_MS 50
#define nautilus_file_info_get_uri test_file_get_uri
#define nautilus_file_info_is_directory test_file_is_directory
#define nautilus_file_info_add_emblem test_file_add_emblem
#define nautilus_file_info_add_string_attribute test_file_add_attribute
#define nautilus_file_info_invalidate_extension_info test_file_invalidate
#define g_volume_monitor_get_mounts test_volume_monitor_get_mounts
#include "fnsync-nautilus.c"
#include <sys/stat.h>
#undef g_volume_monitor_get_mounts
GList *g_volume_monitor_get_mounts(GVolumeMonitor *monitor);
static GMount *socket_probe;
static GMount *socket_foreign;
GList *test_volume_monitor_get_mounts(GVolumeMonitor *monitor) {
    if (socket_probe) {
        GList *mounts = g_list_append(NULL, g_object_ref(socket_probe));
        if (socket_foreign) mounts = g_list_append(mounts, g_object_ref(socket_foreign));
        return mounts;
    }
    return g_volume_monitor_get_mounts(monitor);
}

/* This public API is only needed by the test's standalone menu inspection. */
GList *nautilus_menu_get_items(NautilusMenu *menu);

/* A FileInfo transport double keeps the test on the real provider callbacks.
 * Invalidation clears the rendered emblem and asks the provider to fill it,
 * just as Nautilus does when extension info is invalidated. */
static FNSyncProvider *render_provider;
char *test_file_get_uri(NautilusFileInfo *file) {
    return g_strdup(g_object_get_data(G_OBJECT(file), "uri"));
}
gboolean test_file_is_directory(NautilusFileInfo *file) {
    return GPOINTER_TO_INT(g_object_get_data(G_OBJECT(file), "is_dir")) != 0;
}
void test_file_add_emblem(NautilusFileInfo *file, const char *emblem) {
    g_object_set_data_full(G_OBJECT(file), "emblem", g_strdup(emblem), g_free);
}
void test_file_add_attribute(NautilusFileInfo *file, const char *name, const char *value) {
    g_object_set_data_full(G_OBJECT(file), name, g_strdup(value), g_free);
}
void test_file_invalidate(NautilusFileInfo *file) {
    guint invalidations = GPOINTER_TO_UINT(g_object_get_data(G_OBJECT(file), "invalidations"));
    g_object_set_data(G_OBJECT(file), "invalidations", GUINT_TO_POINTER(invalidations + 1));
    g_object_set_data(G_OBJECT(file), "emblem", NULL);
    fnsync_update_file_info((NautilusInfoProvider *)render_provider, file, NULL, NULL);
}

static gchar *test_runtime;

static void
test_worker_disconnected(gconstpointer data)
{
    WorkerJob *job = g_new0(WorkerJob, 1);
    job->kind = GPOINTER_TO_INT(data);
    job->uris = g_ptr_array_new_with_free_func(g_free);
    g_ptr_array_add(job->uris, g_strdup("file:///tmp/fnsync-test.txt"));
    job->action = g_strdup("download");

    /* No socket exists in the private runtime directory. Cleanup must not free
     * uninitialized reply pointers when the IPC request returns NULL. */
    worker_run(job, NULL);
    g_assert_false(job->ok);
    g_assert_null(job->revision);
    g_assert_null(job->status_items);
    if (job->new_ops)
        g_assert_cmpuint(job->new_ops->len, ==, 0);

    /* The callback needs Nautilus file/provider objects; inspect the worker's
     * result here and remove its queued callback before freeing the job. */
    GSource *completion = g_main_context_find_source_by_user_data(NULL, job);
    g_assert_nonnull(completion);
    g_source_destroy(completion);
    worker_job_free(job);
}

typedef struct {
    int listener;
    SubContext *context;
} DroppedSubscription;

static gpointer
drop_subscription(gpointer data)
{
    DroppedSubscription *server = data;
    int client = accept(server->listener, NULL, NULL);
    g_assert_cmpint(client, >=, 0);
    gchar *request = ipc_read_line(client, 4096);
    g_assert_cmpstr(request, ==, "{\"v\":1,\"method\":\"subscribe\"}\n");
    g_free(request);
    g_atomic_int_set(&server->context->stop_flag, 1);
    close(client); /* Client disappears before sending the acknowledgement. */
    return NULL;
}

static void
test_subscriber_dropped_ack(void)
{
    gchar *path = fnsync_socket_path();
    struct sockaddr_un address = { .sun_family = AF_UNIX };
    g_assert_cmpuint(strlen(path), <, sizeof(address.sun_path));
    g_strlcpy(address.sun_path, path, sizeof(address.sun_path));
    int listener = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    g_assert_cmpint(listener, >=, 0);
    g_assert_cmpint(bind(listener, (struct sockaddr *)&address, sizeof(address)), ==, 0);
    g_assert_cmpint(listen(listener, 1), ==, 0);

    GObject *provider = g_object_new(G_TYPE_OBJECT, NULL);
    SubContext *context = sub_context_new(provider);
    DroppedSubscription server = { listener, context };
    GThread *peer = g_thread_new("drop-subscription", drop_subscription, &server);
    subscriber_thread(sub_context_ref(context));
    g_thread_join(peer);
    g_assert_true(g_atomic_int_get(&context->stop_flag));

    sub_context_unref(context);
    g_object_unref(provider);
    close(listener);
    g_assert_cmpint(unlink(path), ==, 0);
    g_free(path);
}

static void
test_emblem_names(void)
{
    EntryState e = { .state = "transferring", .progress = -1 };
    gchar name[64];
    emblem_for_state(&e, name, sizeof(name));
    g_assert_cmpstr(name, ==, "fnsync-transferring");
    /* A ring rounds down while text preserves the exact share. */
    e.progress = 57;
    emblem_for_state(&e, name, sizeof(name));
    g_assert_cmpstr(name, ==, "fnsync-progress-56");
    e.progress = 100;
    emblem_for_state(&e, name, sizeof(name));
    g_assert_cmpstr(name, ==, "fnsync-progress-100");
    e.state = "loading";
    e.frame = 9;
    emblem_for_state(&e, name, sizeof(name));
    g_assert_cmpstr(name, ==, "fnsync-loading-1");
    e.state = "cached";
    emblem_for_state(&e, name, sizeof(name));
    g_assert_cmpstr(name, ==, "fnsync-cached");
    g_assert_true(is_valid_emblem_state("loading"));
    g_assert_cmpstr(state_label("loading"), ==, tr3("正在加载", "Loading", "読み込み中"));

    /* The share arrives with the state; without it the download is only in flight. */
    RpcReply r;
    g_assert_true(parse_rpc_reply(
        "{\"ok\":true,\"items\":["
        "{\"uri\":\"file:///a\",\"state\":\"transferring\",\"progress\":57},"
        "{\"uri\":\"file:///b\",\"state\":\"transferring\",\"progress\":null}]}",
        &r));
    g_assert_nonnull(r.items);
    g_assert_cmpuint(r.items->len, ==, 2);
    EntryState *a = g_ptr_array_index(r.items, 0);
    EntryState *b = g_ptr_array_index(r.items, 1);
    g_assert_cmpint(a->progress, ==, 57);
    g_assert_cmpint(b->progress, ==, -1);
    /* A new share is a change the file has to be told about. */
    g_assert_false(entry_state_equal(a, b));
    rpc_reply_clear(&r);
}

/* Every emblem the provider can ask for has to be installed with it. */
static void
test_every_emblem_has_an_icon(void)
{
    const char *states[] = { "online", "cached",   "pinned",       "waiting", "transferring",
                             "dirty",   "conflict", "loading" };
    EntryState e = { .progress = -1 };
    gchar name[64], path[PATH_MAX];
    for (guint i = 0; i < G_N_ELEMENTS(states); i++) {
        e.state = (gchar *)states[i];
        for (e.progress = -1; e.progress <= 100; e.progress += PROGRESS_STEP) {
            for (e.frame = 0; e.frame < LOADING_FRAMES * 2; e.frame++) {
                emblem_for_state(&e, name, sizeof(name));
                g_snprintf(path, sizeof(path), "%s%s.svg", FNSYNC_EMBLEM_DIR, name);
                if (!g_file_test(path, G_FILE_TEST_EXISTS))
                    g_error("no icon for emblem %s", name);
            }
        }
    }
}

static void
apply_status_fixture(FNSyncProvider *provider, GObject *file, const char *json)
{
    RpcReply reply;
    g_assert_true(parse_rpc_reply(json, &reply));
    WorkerJob *job = g_new0(WorkerJob, 1);
    job->kind = JOB_FLUSH;
    job->self = g_object_ref(provider);
    job->ok = TRUE;
    job->status_items = g_steal_pointer(&reply.items);
    job->file_refs = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_object_unref);
    g_hash_table_insert(job->file_refs, g_strdup("file:///tmp/icon-fixture"), g_object_ref(file));
    worker_complete_idle(job);
    rpc_reply_clear(&reply);
}

static void
assert_menu_and_properties(FNSyncProvider *provider, GObject *file, const char *status,
                           const char *progress)
{
    GList files = { .data = file };
    GList *menus = build_menu_for_files(provider, &files);
    g_assert_nonnull(menus);
    gchar *title = NULL;
    g_object_get(menus->data, "label", &title, NULL);
    gchar *expected = g_strdup_printf("FNSync · %s", status);
    g_assert_cmpstr(title, ==, expected);
    g_free(title);
    g_free(expected);
    NautilusMenu *submenu = NULL;
    g_object_get(menus->data, "menu", &submenu, NULL);
    GList *items = nautilus_menu_get_items(submenu);
    g_assert_nonnull(items);
    g_object_get(items->data, "label", &title, NULL);
    expected = g_strdup_printf("Status: %s", status);
    g_assert_cmpstr(title, ==, expected);
    g_free(title);
    g_free(expected);
    GPtrArray *weak_items = g_ptr_array_new_with_free_func(g_free);
    for (GList *l = items; l; l = l->next) {
        GWeakRef *weak = g_new0(GWeakRef, 1);
        g_weak_ref_init(weak, l->data);
        g_ptr_array_add(weak_items, weak);
    }
    g_list_free_full(items, g_object_unref);
    g_object_unref(submenu);
    g_list_free_full(menus, g_object_unref);
    /* Nautilus 50.2.2's menu finalizer frees the list but retains item refs.
     * Release those standalone fixture refs without changing production code;
     * if a later library releases them itself, the weak ref is already empty. */
    for (guint i = 0; i < weak_items->len; i++) {
        GWeakRef *weak = g_ptr_array_index(weak_items, i);
        GObject *retained = g_weak_ref_get(weak);
        if (retained) {
            g_object_unref(retained);
            g_object_unref(retained);
        }
        g_weak_ref_clear(weak);
    }
    g_ptr_array_unref(weak_items);

    GList *models = fnsync_get_models((NautilusPropertiesModelProvider *)provider, &files);
    g_assert_nonnull(models);
    GListModel *rows = NULL;
    g_object_get(models->data, "model", &rows, NULL);
    gboolean found_progress = FALSE;
    for (guint i = 0; i < g_list_model_get_n_items(rows); i++) {
        GObject *row = g_list_model_get_item(rows, i);
        gchar *name = NULL, *value = NULL;
        g_object_get(row, "name", &name, "value", &value, NULL);
        if (strcmp(name, "Sync Status") == 0)
            g_assert_cmpstr(value, ==, status);
        if (strcmp(name, "Transfer Progress") == 0) {
            found_progress = TRUE;
            g_assert_cmpstr(value, ==, progress);
        }
        g_free(name);
        g_free(value);
        g_object_unref(row);
    }
    g_assert_cmpint(found_progress, ==, progress != NULL);
    g_object_unref(rows);
    g_list_free_full(models, g_object_unref);
}

static void
test_download_refreshes_the_rendered_emblem(void)
{
    FNSyncProvider *provider = g_object_new(fnsync_provider_get_type(), NULL);
    render_provider = provider;
    GObject *file = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(file, "uri", g_strdup("file:///tmp/icon-fixture"), g_free);
    fnsync_update_file_info((NautilusInfoProvider *)provider, (NautilusFileInfo *)file, NULL, NULL);
    const struct {
        const char *fields, *emblem, *status, *progress;
    } stages[] = {
        { "\"state\":\"online\",\"phase\":null", "fnsync-online", "Cloud Only", NULL },
        { "\"state\":\"online\",\"phase\":\"preparing\",\"progress\":null", "fnsync-loading-0", "Preparing", NULL },
        { "\"state\":\"loading\",\"phase\":\"downloading\",\"progress\":null", "fnsync-loading-0", "Downloading", NULL },
        { "\"state\":\"transferring\",\"phase\":\"downloading\",\"progress\":56", "fnsync-progress-56", "Downloading 56%", "56%" },
        { "\"state\":\"transferring\",\"phase\":\"downloading\",\"progress\":57", "fnsync-progress-56", "Downloading 57%", "57%" },
        { "\"state\":\"transferring\",\"phase\":\"uploading\",\"progress\":57", "fnsync-progress-56", "Uploading 57%", "57%" },
        { "\"state\":\"transferring\",\"phase\":\"uploading\",\"progress\":null", "fnsync-loading-0", "Uploading", NULL },
        { "\"state\":\"transferring\",\"phase\":\"verifying\",\"progress\":100", "fnsync-loading-0", "Verifying", NULL },
        { "\"state\":\"transferring\",\"phase\":\"saving\",\"progress\":100", "fnsync-loading-0", "Saving", NULL },
        { "\"state\":\"cached\",\"phase\":null,\"progress\":null", "fnsync-cached", "Cached Locally", NULL },
        { "\"state\":\"pinned\",\"phase\":null,\"pinned\":true", "fnsync-pinned", "Pinned Locally", NULL },
        { "\"state\":\"transferring\",\"progress\":57", "fnsync-progress-56", "Syncing 57%", "57%" },
        { "\"state\":\"online\",\"phase\":null", "fnsync-online", "Cloud Only", NULL },
    };
    for (guint i = 0; i < G_N_ELEMENTS(stages); i++) {
        gchar *json = g_strdup_printf("{\"ok\":true,\"items\":[{\"uri\":\"file:///tmp/icon-fixture\",%s}]}", stages[i].fields);
        apply_status_fixture(provider, file, json);
        g_assert_cmpstr(g_object_get_data(file, "emblem"), ==, stages[i].emblem);
        g_assert_cmpstr(g_object_get_data(file, "fnsync_status"), ==, stages[i].status);
        assert_menu_and_properties(provider, file, stages[i].status, stages[i].progress);
        guint invalidations = GPOINTER_TO_UINT(g_object_get_data(file, "invalidations"));
        apply_status_fixture(provider, file, json);
        g_assert_cmpuint(GPOINTER_TO_UINT(g_object_get_data(file, "invalidations")), ==, invalidations);
        gchar *metrics = g_strdup_printf("{\"ok\":true,\"items\":[{\"uri\":\"file:///tmp/icon-fixture\",%s,\"received\":123,\"total\":456,\"speed_bps\":10,\"eta_seconds\":2}]}", stages[i].fields);
        apply_status_fixture(provider, file, metrics);
        g_assert_cmpuint(GPOINTER_TO_UINT(g_object_get_data(file, "invalidations")), ==, invalidations);
        g_free(metrics);
        g_free(json);
    }
    g_object_unref(file);
    g_object_unref(provider);
    render_provider = NULL;
}

static void
test_zero_size_property_refreshes_when_size_becomes_known(void)
{
    FNSyncProvider *provider = g_object_new(fnsync_provider_get_type(), NULL);
    render_provider = provider;
    GObject *file = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(file, "uri", g_strdup("file:///tmp/icon-fixture"), g_free);
    fnsync_update_file_info((NautilusInfoProvider *)provider, (NautilusFileInfo *)file, NULL, NULL);
    apply_status_fixture(provider, file, "{\"ok\":true,\"items\":[{\"uri\":\"file:///tmp/icon-fixture\",\"state\":\"online\"}]}");
    guint invalidations = GPOINTER_TO_UINT(g_object_get_data(file, "invalidations"));
    apply_status_fixture(provider, file, "{\"ok\":true,\"items\":[{\"uri\":\"file:///tmp/icon-fixture\",\"state\":\"online\",\"size\":0}]}");
    g_assert_cmpuint(GPOINTER_TO_UINT(g_object_get_data(file, "invalidations")), ==, invalidations + 1);
    GList files = { .data = file };
    GList *models = fnsync_get_models((NautilusPropertiesModelProvider *)provider, &files);
    GListModel *rows = NULL;
    g_object_get(models->data, "model", &rows, NULL);
    gboolean found_size = FALSE;
    for (guint i = 0; i < g_list_model_get_n_items(rows); i++) {
        GObject *row = g_list_model_get_item(rows, i);
        gchar *name = NULL, *value = NULL;
        g_object_get(row, "name", &name, "value", &value, NULL);
        if (strcmp(name, "File Size") == 0) {
            found_size = TRUE;
            g_assert_cmpstr(value, ==, "0 B");
        }
        g_free(name);
        g_free(value);
        g_object_unref(row);
    }
    g_assert_true(found_size);
    g_object_unref(rows);
    g_list_free_full(models, g_object_unref);
    g_object_unref(file);
    g_object_unref(provider);
    render_provider = NULL;
}

static void
test_indeterminate_progress_does_not_invalidate_file_info(void)
{
    FNSyncProvider *provider = g_object_new(fnsync_provider_get_type(), NULL);
    render_provider = provider;
    GObject *file = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(file, "uri", g_strdup("file:///tmp/icon-fixture"), g_free);
    fnsync_update_file_info((NautilusInfoProvider *)provider, (NautilusFileInfo *)file, NULL, NULL);
    apply_status_fixture(provider, file, "{\"ok\":true,\"items\":[{\"uri\":\"file:///tmp/icon-fixture\",\"state\":\"transferring\",\"phase\":\"verifying\",\"progress\":100}]}");
    guint invalidations = GPOINTER_TO_UINT(g_object_get_data(file, "invalidations"));
    apply_status_fixture(provider, file, "{\"ok\":true,\"items\":[{\"uri\":\"file:///tmp/icon-fixture\",\"state\":\"transferring\",\"phase\":\"verifying\",\"progress\":99}]}");
    g_assert_cmpuint(GPOINTER_TO_UINT(g_object_get_data(file, "invalidations")), ==, invalidations);
    g_assert_cmpstr(g_object_get_data(file, "fnsync_status"), ==, "Verifying");
    g_object_unref(file);
    g_object_unref(provider);
    render_provider = NULL;
}

static void
test_indeterminate_phases_animate_and_stop_after_publication(void)
{
    FNSyncProvider *provider = g_object_new(fnsync_provider_get_type(), NULL);
    render_provider = provider;
    GObject *file = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(file, "uri", g_strdup("file:///tmp/icon-fixture"), g_free);
    fnsync_update_file_info((NautilusInfoProvider *)provider, (NautilusFileInfo *)file, NULL, NULL);
    const char *phases[] = { "preparing", "verifying", "saving" };
    for (guint i = 0; i < G_N_ELEMENTS(phases); i++) {
        gchar *json = g_strdup_printf("{\"ok\":true,\"items\":[{\"uri\":\"file:///tmp/icon-fixture\",\"state\":\"online\",\"phase\":\"%s\"}]}", phases[i]);
        apply_status_fixture(provider, file, json);
        g_free(json);
        g_assert_cmpuint(provider->activity_id, !=, 0);
        g_hash_table_remove_all(provider->pending);
        provider->activity_tick = 0;
        g_assert_true(activity_tick_cb(provider));
        g_assert_cmpstr(g_object_get_data(file, "emblem"), ==, "fnsync-loading-1");
        g_assert_cmpuint(g_hash_table_size(provider->pending), ==, 0);
        g_assert_true(activity_tick_cb(provider));
        g_assert_true(g_hash_table_contains(provider->pending, "file:///tmp/icon-fixture"));
        g_assert_cmpstr(g_object_get_data(file, "emblem"), ==, "fnsync-loading-2");
        apply_status_fixture(provider, file, "{\"ok\":true,\"items\":[{\"uri\":\"file:///tmp/icon-fixture\",\"state\":\"cached\",\"phase\":null}]}");
        guint timer = provider->activity_id;
        g_assert_false(activity_tick_cb(provider));
        g_assert_cmpuint(provider->activity_id, ==, 0);
        g_source_remove(timer);
        g_assert_cmpstr(g_object_get_data(file, "emblem"), ==, "fnsync-cached");
    }
    g_object_unref(file);
    g_object_unref(provider);
    render_provider = NULL;
}

/* C12: unified delete selection batching. */
static void
test_fix026_c12_batches_split_513_short_uris_into_512_and_1(void)
{
    GPtrArray *uris = g_ptr_array_new_with_free_func(g_free);
    for (int i = 0; i < 513; i++)
        g_ptr_array_add(uris, g_strdup_printf("file:///sync/item-%d", i));
    GArray *bounds = g_array_new(FALSE, FALSE, sizeof(guint));
    g_assert_true(delete_split_batches(uris, bounds));
    g_assert_cmpuint(bounds->len / 2, ==, 2);
    g_assert_cmpuint(g_array_index(bounds, guint, 1) - g_array_index(bounds, guint, 0), ==, 512);
    g_assert_cmpuint(g_array_index(bounds, guint, 3) - g_array_index(bounds, guint, 2), ==, 1);
    /* Every URI appears exactly once across the batches. */
    GHashTable *seen = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, NULL);
    for (guint b = 0; b < bounds->len / 2; b++) {
        for (guint i = g_array_index(bounds, guint, b * 2); i < g_array_index(bounds, guint, b * 2 + 1); i++)
            g_hash_table_add(seen, g_strdup(g_ptr_array_index(uris, i)));
    }
    g_assert_cmpuint(g_hash_table_size(seen), ==, 513);
    g_hash_table_unref(seen);
    g_array_unref(bounds);
    g_ptr_array_unref(uris);
}

static void
test_fix026_c12_batch_request_shapes_fit_both_limits(void)
{
    GPtrArray *uris = g_ptr_array_new_with_free_func(g_free);
    for (int i = 0; i < 512; i++)
        g_ptr_array_add(uris, g_strdup_printf("file:///sync/item-%d", i));
    GArray *bounds = g_array_new(FALSE, FALSE, sizeof(guint));
    g_assert_true(delete_split_batches(uris, bounds));
    for (guint b = 0; b < bounds->len / 2; b++) {
        guint start = g_array_index(bounds, guint, b * 2);
        guint end = g_array_index(bounds, guint, b * 2 + 1);
        g_assert_cmpuint(delete_request_length("delete_preview", NULL, uris, start, end), <=, 512 * 1024);
        g_assert_cmpuint(delete_request_length("apply", "delete", uris, start, end), <=, 512 * 1024);
        g_assert_cmpuint(end - start, <=, 512);
    }
    g_array_unref(bounds);
    g_ptr_array_unref(uris);
}

static void
test_fix026_c12_overlong_single_uri_is_refused(void)
{
    GPtrArray *uris = g_ptr_array_new_with_free_func(g_free);
    GString *long_uri = g_string_new("file:///sync/");
    for (int i = 0; i < 600 * 1024; i++) g_string_append_c(long_uri, 'x');
    g_ptr_array_add(uris, g_strdup(long_uri->str));
    g_string_free(long_uri, TRUE);
    GArray *bounds = g_array_new(FALSE, FALSE, sizeof(guint));
    g_assert_false(delete_split_batches(uris, bounds));
    g_array_unref(bounds);
    g_ptr_array_unref(uris);
}

static void
test_fix026_c12_entry_state_copy_carries_delete_allowed(void)
{
    EntryState *src = g_new0(EntryState, 1);
    src->uri = g_strdup("file:///sync/a");
    src->state = g_strdup("cached");
    src->delete_allowed = TRUE;
    EntryState *copy = entry_state_copy(src);
    g_assert_true(copy->delete_allowed);
    entry_state_free(copy);
    entry_state_free(src);
}

/* C13: partial delete success — first batch accepted, second refused, the
 * third must never be sent. A local socket server replies to each request
 * connection in a scripted order. */
typedef struct {
    int listener;
    gint64 requests;   /* total accepted connections (atomic-ish under mutex) */
    GMutex lock;
    gboolean stop;
} MockServer;

static const char *mock_server_reply(MockServer *m)
{
    gint64 n;
    g_mutex_lock(&m->lock);
    m->requests += 1;
    n = m->requests;
    g_mutex_unlock(&m->lock);
    /* 1-3: delete_preview batches (all succeed). 4: apply batch 1 -> id 7.
     * 5: apply batch 2 -> hard refusal (close without a reply). */
    if (n <= 3) return "{\"ok\":true,\"placeholders\":0,\"local_files\":0,\"blocked\":0,\"dirs\":0}\n";
    if (n == 4) return "{\"ok\":true,\"id\":7}\n";
    return NULL;
}

static gpointer
mock_server_run(gpointer data)
{
    MockServer *m = data;
    while (!m->stop) {
        int client = accept(m->listener, NULL, NULL);
        if (client < 0) continue;
        char buf[65536];
        ssize_t got = read(client, buf, sizeof(buf) - 1);
        (void)got;
        const char *reply = mock_server_reply(m);
        if (reply) {
            ssize_t ignored = write(client, reply, strlen(reply));
            (void)ignored;
        }
        close(client);
    }
    return NULL;
}

static MockServer *
mock_server_start(void)
{
    gchar *path = fnsync_socket_path();
    g_assert_nonnull(path);
    MockServer *m = g_new0(MockServer, 1);
    g_mutex_init(&m->lock);
    m->listener = socket(AF_UNIX, SOCK_STREAM, 0);
    struct sockaddr_un addr = { .sun_family = AF_UNIX };
    strncpy(addr.sun_path, path, sizeof(addr.sun_path) - 1);
    unlink(path);
    g_assert_cmpint(bind(m->listener, (struct sockaddr *)&addr, sizeof(addr)), ==, 0);
    g_assert_cmpint(listen(m->listener, 16), ==, 0);
    g_free(path);
    GThread *t = g_thread_new("mock", mock_server_run, m);
    g_thread_unref(t);
    return m;
}

static void
mock_server_stop(MockServer *m)
{
    m->stop = TRUE;
    shutdown(m->listener, SHUT_RDWR);
    close(m->listener);
    /* Give the accept loop a moment to observe the stop flag. */
    g_usleep(50000);
    gchar *path = fnsync_socket_path();
    unlink(path);
    g_free(path);
    g_mutex_clear(&m->lock);
    g_free(m);
}

static void
test_fix026_c13_delete_partial_failure_stops_later_batches(void)
{
    MockServer *server = mock_server_start();
    /* zenity must exist and return success so the preview->confirm->apply
     * chain proceeds inside the worker thread. */
    gchar *tmp = g_dir_make_tmp("fnsync-c13-XXXXXX", NULL);
    gchar *zenity = g_build_filename(tmp, "zenity", NULL);
    g_assert_true(g_file_set_contents(zenity, "#!/bin/sh\nexit 0\n", -1, NULL));
    g_assert_cmpint(chmod(zenity, 0755), ==, 0);
    const char *old_path = g_getenv("PATH");
    gchar *new_path = g_strdup_printf("%s:%s", tmp, old_path ? old_path : "");
    g_setenv("PATH", new_path, TRUE);

    WorkerJob *job = g_new0(WorkerJob, 1);
    job->kind = JOB_APPLY;
    job->action = g_strdup("delete");
    job->uris = g_ptr_array_new_with_free_func(g_free);
    for (int i = 0; i < 1025; i++)
        g_ptr_array_add(job->uris, g_strdup_printf("file:///sync/item-%d", i));
    worker_run(job, NULL);
    /* Batch 1 was accepted (op id 7); batch 2 was refused; batch 3 (1 URI)
     * must never have been submitted: exactly 5 connections happened. */
    g_assert_false(job->ok);
    g_assert_nonnull(job->new_ops);
    g_assert_cmpuint(job->new_ops->len, ==, 1);
    g_assert_cmpuint(g_array_index(job->new_ops, guint64, 0), ==, 7);
    g_mutex_lock(&server->lock);
    gint64 requests = server->requests;
    g_mutex_unlock(&server->lock);
    g_assert_cmpint(requests, ==, 5);
    GSource *completion = g_main_context_find_source_by_user_data(NULL, job);
    if (completion) g_source_destroy(completion);
    worker_job_free(job);
    g_setenv("PATH", old_path ? old_path : "", TRUE);
    g_free(new_path);
    g_free(zenity);
    rmdir(tmp);
    g_free(tmp);
    mock_server_stop(server);
}

/* C13/C-2: the delete menu targets own their URIs, so releasing the cached
 * entry states before the item activates cannot dangle. */
static void
test_fix026_c13_menu_delete_survives_states_release(void)
{
    FNSyncProvider *provider = g_object_new(fnsync_provider_get_type(), NULL);
    const char *json = "{\"ok\":true,\"items\":[{\"uri\":\"file:///sync/a\",\"state\":\"cached\",\"rel_path\":\"a\",\"delete_allowed\":true}]}";
    RpcReply reply;
    g_assert_true(parse_rpc_reply(json, &reply));
    for (guint i = 0; i < reply.items->len; i++) {
        EntryState *e = g_ptr_array_index(reply.items, i);
        g_hash_table_replace(provider->states, g_strdup(e->uri), entry_state_copy(e));
    }
    rpc_reply_clear(&reply);
    /* A plain GObject standing in for the selected Nautilus file. */
    GObject *file = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(file, "uri", g_strdup("file:///sync/a"), g_free);
    GList files = { .data = file };
    GList *menus = build_menu_for_files(provider, &files);
    g_assert_nonnull(menus);
    NautilusMenu *submenu = NULL;
    g_object_get(menus->data, "menu", &submenu, NULL);
    GList *items = nautilus_menu_get_items(submenu);
    NautilusMenuItem *delete_item = NULL;
    GPtrArray *weak_items = g_ptr_array_new_with_free_func(g_free);
    for (GList *l = items; l; l = l->next) {
        gchar *name = NULL;
        g_object_get(l->data, "name", &name, NULL);
        if (g_strcmp0(name, "FNSync::delete") == 0) delete_item = l->data;
        g_free(name);
        GWeakRef *weak = g_new0(GWeakRef, 1);
        g_weak_ref_init(weak, l->data);
        g_ptr_array_add(weak_items, weak);
    }
    g_assert_nonnull(delete_item);
    g_object_ref(delete_item);
    g_list_free_full(items, g_object_unref);
    g_object_unref(submenu);
    g_list_free_full(menus, g_object_unref);
    /* Nautilus's menu finalizer retains item refs; release our standalone
     * fixture refs the same way the other menu tests do. */
    for (guint i = 0; i < weak_items->len; i++) {
        GWeakRef *weak = g_ptr_array_index(weak_items, i);
        GObject *retained = g_weak_ref_get(weak);
        if (retained) {
            g_object_unref(retained);
            g_object_unref(retained);
        }
        g_weak_ref_clear(weak);
    }
    g_ptr_array_unref(weak_items);
    g_object_unref(file);
    /* Drop every cached state the menu was built from, then activate. */
    g_hash_table_remove_all(provider->states);
    g_signal_emit_by_name(delete_item, "activate");
    /* Drain the worker pool's queued job (it fails fast: no server) and run
     * the queued completion idle so the job itself is freed. The provider
     * stays alive so its own refresh paths keep a valid pool. */
    for (int spin = 0; spin < 2000; spin++) {
        g_usleep(1000);
        g_main_context_iteration(NULL, FALSE);
    }
    g_object_unref(delete_item);
    g_object_unref(provider);
}

static void
test_delete_capability_is_explicit_and_preview_counts_decode(void)
{
    RpcReply legacy, allowed, preview;
    g_assert_true(parse_rpc_reply("{\"ok\":true,\"items\":[{\"uri\":\"file:///sync/a\",\"state\":\"online\",\"rel_path\":\"a\"}]}", &legacy));
    g_assert_true(parse_rpc_reply("{\"ok\":true,\"items\":[{\"uri\":\"file:///sync/a\",\"state\":\"online\",\"rel_path\":\"a\",\"delete_allowed\":true}]}", &allowed));
    EntryState *a = g_ptr_array_index(legacy.items, 0);
    EntryState *b = g_ptr_array_index(allowed.items, 0);
    g_assert_false(a->delete_allowed);
    g_assert_true(b->delete_allowed);
    g_assert_false(entry_state_equal(a, b));
    g_assert_true(parse_rpc_reply("{\"ok\":true,\"placeholders\":7,\"local_files\":2,\"blocked\":1,\"dirs\":3}", &preview));
    g_assert_cmpuint(preview.placeholders, ==, 7);
    g_assert_cmpuint(preview.local_files, ==, 2);
    g_assert_cmpuint(preview.blocked, ==, 1);
    g_assert_cmpuint(preview.dirs, ==, 3);
    rpc_reply_clear(&legacy); rpc_reply_clear(&allowed); rpc_reply_clear(&preview);
}


/* -------------------------------------------------------------------------- */
/* File-manager grouping                                                     */
/* -------------------------------------------------------------------------- */

/* A real GObject implementing GMount, so the ownership arithmetic runs on the
 * same interface the extension sees in Nautilus. */
typedef struct { GObject parent; gchar *root; } ProbeMount;
typedef struct { GObjectClass parent; } ProbeMountClass;

static GFile *
probe_get_root(GMount *m)
{
    return g_file_new_for_path(((ProbeMount *)m)->root);
}

static void
probe_iface_init(GMountIface *iface)
{
    iface->get_root = probe_get_root;
}

G_DEFINE_TYPE_WITH_CODE(ProbeMount, probe_mount, G_TYPE_OBJECT,
                        G_IMPLEMENT_INTERFACE(G_TYPE_MOUNT, probe_iface_init))

static void
probe_mount_init(ProbeMount *m)
{
    (void) m;
}

static void
probe_mount_finalize(GObject *object)
{
    g_free(((ProbeMount *)object)->root);
    G_OBJECT_CLASS(probe_mount_parent_class)->finalize(object);
}

static void
probe_mount_class_init(ProbeMountClass *k)
{
    G_OBJECT_CLASS(k)->finalize = probe_mount_finalize;
}

static GMount *
probe_new(const gchar *root)
{
    ProbeMount *mount = g_object_new(probe_mount_get_type(), NULL);
    mount->root = g_strdup(root);
    return G_MOUNT(mount);
}

static void
test_places_ownership(void)
{
    GMount *m = probe_new("/tmp/places-A");
    PlacesOwned *owned = places_owned_new();
    /* A foreign count stays untouched by our pair. */
    g_mount_shadow(m);
    g_assert_true(places_set_hidden(owned, m, TRUE));
    g_assert_false(places_set_hidden(owned, m, TRUE));
    g_assert_true(places_set_hidden(owned, m, FALSE));
    g_assert_false(places_set_hidden(owned, m, FALSE));
    /* The foreign count survives, so the object is still hidden. */
    g_assert_true(g_mount_is_shadowed(m));
    g_mount_unshadow(m);
    g_assert_false(g_mount_is_shadowed(m));
    places_owned_free(owned);
    g_object_unref(m);
}

static void
test_places_release_all_returns_every_count(void)
{
    GMount *a = probe_new("/tmp/places-A");
    GMount *b = probe_new("/tmp/places-B");
    PlacesOwned *owned = places_owned_new();
    g_assert_true(places_set_hidden(owned, a, TRUE));
    g_assert_true(places_set_hidden(owned, b, TRUE));
    g_assert_true(g_mount_is_shadowed(a) && g_mount_is_shadowed(b));
    places_release_all(owned, NULL, NULL, NULL);
    g_assert_false(g_mount_is_shadowed(a));
    g_assert_false(g_mount_is_shadowed(b));
    g_assert_cmpuint(g_hash_table_size(owned->owned), ==, 0);
    /* A second release is a no-op. */
    places_release_all(owned, NULL, NULL, NULL);
    places_owned_free(owned);
    g_object_unref(a);
    g_object_unref(b);
}

static void
test_places_apply_keeps_the_last_reference_until_notified(void)
{
    FNSyncProvider *self = g_object_new(fnsync_provider_get_type(), NULL);
    self->places_authorised = TRUE;
    GMount *mount = probe_new("/tmp/retired-mount");
    gpointer alive = mount;
    g_object_add_weak_pointer(G_OBJECT(mount), &alive);
    g_assert_true(places_set_hidden(self->hidden, mount, TRUE));
    g_object_unref(mount); /* The owned set now holds the only strong reference. */
    GPtrArray *verified = g_ptr_array_new_with_free_func(places_candidate_free);
    PlacesCandidate *candidate = g_new0(PlacesCandidate, 1);
    candidate->root = g_strdup("/tmp/another-mount");
    candidate->mount_id = 1;
    g_ptr_array_add(verified, candidate);
    places_apply(self, verified);
    g_assert_null(alive);
    g_assert_cmpuint(places_owned_size(self->hidden), ==, 0);
    places_set_free(verified);
    g_object_unref(self);
}

static void
test_places_frame_parsing(void)
{
    gboolean places = TRUE;
    GPtrArray *mounts = NULL;
    /* A complete authorisation carries the verified roots and IDs. */
    g_assert_true(places_parse_frame(
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[{\"root\":\"/tmp/a\",\"mount_id\":78}]}",
        &places, &mounts));
    g_assert_true(places);
    g_assert_cmpuint(mounts->len, ==, 1);
    PlacesCandidate *c = g_ptr_array_index(mounts, 0);
    g_assert_cmpstr(c->root, ==, "/tmp/a");
    g_assert_cmpuint(c->mount_id, ==, 78);
    places_set_free(mounts);
    /* An event frame keeps the same meaning. */
    g_assert_true(places_parse_frame(
        "{\"v\":1,\"event\":\"changes\",\"revision\":\"1:2\",\"places\":false}",
        &places, &mounts));
    g_assert_false(places);
    g_assert_null(mounts);
    g_assert_true(places_parse_frame("{\"v\":1,\"event\":\"changes\",\"revision\":\"2\",\"places\":true}", &places, &mounts));
    g_assert_true(places);
    g_assert_false(places_parse_frame("{\"v\":1,\"event\":\"changes\",\"event\":\"changes\",\"places\":true}", &places, &mounts));
    g_assert_false(places_parse_frame("{\"v\":1,\"event\":\"changes\",\"revision\":\"1\",\"revision\":\"2\",\"places\":true}", &places, &mounts));
    g_assert_false(places_parse_frame("{\"ok\":true,\"places\":true}", &places, &mounts));
    g_assert_false(places_parse_frame("{\"v\":1,\"ok\":true,\"places\":true,\"unknown\":not-json}", &places, &mounts));
    /* Every rejection path leaves the authorisation off. */
    const gchar *bad[] = {
        NULL,
        "",
        "{}",
        "\"true\"",
        "{\"v\":1,\"ok\":true}",
        "{\"v\":1,\"ok\":true,\"places\":\"true\"}",
        "{\"v\":1,\"ok\":true,\"places\":1}",
        "{\"v\":1,\"ok\":true,\"places\":null}",
        "{\"v\":2,\"ok\":true,\"places\":true}",
        "{\"v\":1,\"ok\":false,\"places\":true}",
        "{\"v\":1,\"ok\":true,\"places\":true}extra",
        "{\"v\":1,\"ok\":true,\"places\":true",
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[}",
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[{\"root\":\"rel\",\"mount_id\":1}]}",
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[{\"root\":\"/a\",\"mount_id\":0}]}",
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[{\"root\":\"/a\",\"mount_id\":-1}]}",
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[{\"root\":\"/a\",\"mount_id\":1.5}]}",
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[{\"root\":\"/a\",\"mount_id\":99999999999999999999999}]}",
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[{\"mount_id\":1}]}",
        "{\"v\":1,\"ok\":true,\"places\":false,\"places_mounts\":[{\"root\":\"/a\",\"mount_id\":1}]}",
    };
    /* Repeated keys are ambiguous and always refused. */
    g_assert_false(places_parse_frame(
        "{\"v\":1,\"ok\":true,\"places\":true,\"places\":true}", &places, &mounts));
    /* An unknown key is skipped as one whole JSON value. */
    g_assert_true(places_parse_frame(
        "{\"v\":1,\"ok\":true,\"extra\":{\"a\":[1,2]},\"places\":true}", &places, &mounts));
    g_assert_true(places);
    places_set_free(mounts);
    for (gsize i = 0; i < G_N_ELEMENTS(bad); i++) {
        places = TRUE;
        mounts = (GPtrArray*)0x1;
        gboolean parsed = places_parse_frame(bad[i], &places, &mounts);
        if (parsed) {
            g_test_message("refused case %zu accepted: %s", i, bad[i]);
        }
        g_assert_false(parsed);
        g_assert_false(places);
        g_assert_null(mounts);
    }

}

static void
test_places_parse_escapes(void)
{
    gboolean places = TRUE;
    GPtrArray *mounts = NULL;
    g_assert_true(places_parse_frame(
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[{\"root\":\"/tmp/a\\u0020b\",\"mount_id\":3}]}",
        &places, &mounts));
    g_assert_true(places);
    g_assert_cmpstr(((PlacesCandidate *) g_ptr_array_index(mounts, 0))->root, ==, "/tmp/a b");
    places_set_free(mounts);
    /* An embedded NUL escape is refused instead of truncating a path. */
    places = TRUE;
    g_assert_false(places_parse_frame(
        "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[{\"root\":\"/tmp/a\\u0000b\",\"mount_id\":3}]}",
        &places, &mounts));
}

static void
test_places_authorisation_toggle(void)
{
    FNSyncProvider *self = g_object_new(fnsync_provider_get_type(), NULL);
    GMount *m = probe_new("/tmp/places-C");
    g_assert_true(places_set_hidden(self->hidden, m, TRUE));
    self->places_authorised = TRUE;
    places_on_authorisation(self, FALSE);
    g_assert_false(self->places_authorised);
    g_assert_cmpuint(g_hash_table_size(self->hidden->owned), ==, 0);
    g_assert_false(g_mount_is_shadowed(m));
    g_assert_null(self->monitor);
    /* A second withdrawal is harmless. */
    places_on_authorisation(self, FALSE);
    g_object_unref(m);
    places_stop(self, FALSE);
    g_object_unref(self);
}


/* -------------------------------------------------------------------------- */
/* Cross-process grouping fixture (run by app/tests/verify_places.py)          */
/* -------------------------------------------------------------------------- */

typedef struct {
    const gchar *signal;
    GString     *roots;
    gint64       last_poll;
} PlacesSocketState;

static PlacesSocketState socket_state;

static gboolean
socket_file_exists(const gchar *name)
{
    gchar *path = g_build_filename(socket_state.signal, name, NULL);
    gboolean exists = g_file_test(path, G_FILE_TEST_EXISTS);
    g_free(path);
    return exists;
}

static void places_count_changed(guint *count) { (*count)++; }

static void
test_places_repeated_refresh_and_replaced_mount(void)
{
    FNSyncProvider *self = g_object_new(fnsync_provider_get_type(), NULL);
    g_atomic_int_set(&self->sub_ctx->stop_flag, 1);
    self->places_authorised = TRUE;
    self->places_inflight = TRUE; /* Topology events coalesce behind a pending query. */
    self->monitor = g_volume_monitor_get();
    GMount *old = probe_new("/tmp/replaced-mount");
    socket_probe = g_object_ref(old);
    socket_foreign = probe_new("/tmp/replaced-mount-extra");
    g_mount_shadow(old);
    guint changes = 0;
    g_signal_connect_swapped(old, "changed", G_CALLBACK(places_count_changed), &changes);
    GPtrArray *verified = places_set_new();
    PlacesCandidate *candidate = g_new0(PlacesCandidate, 1);
    candidate->root = g_strdup("/tmp/replaced-mount"); candidate->mount_id = 1;
    g_ptr_array_add(verified, candidate);
    for (guint i = 0; i < 20; i++) places_apply(self, verified);
    g_assert_cmpuint(changes, ==, 1);
    g_assert_cmpuint(places_owned_size(self->hidden), ==, 1);
    g_assert_false(g_mount_is_shadowed(socket_foreign));
    places_on_mount_removed(self->monitor, old, self);
    g_assert_cmpuint(changes, ==, 2);
    g_assert_true(g_mount_is_shadowed(old)); /* The foreign count remains. */
    g_clear_object(&socket_probe);
    socket_probe = probe_new("/tmp/replaced-mount");
    places_apply(self, verified);
    g_assert_true(g_mount_is_shadowed(socket_probe));
    g_assert_false(g_hash_table_contains(self->hidden->owned, old));
    places_on_authorisation(self, FALSE);
    places_on_authorisation(self, FALSE);
    g_assert_false(g_mount_is_shadowed(socket_probe));
    g_assert_true(g_mount_is_shadowed(old));
    g_mount_unshadow(old);
    g_assert_false(g_mount_is_shadowed(old));
    places_set_free(verified);
    g_object_unref(old);
    g_clear_object(&socket_probe);
    g_clear_object(&socket_foreign);
    g_object_unref(self);
}

typedef struct { int listener; gint started; gint release; } BlockedPlaces;

static gpointer
blocked_places_reply(gpointer data)
{
    BlockedPlaces *server = data;
    int fd = accept(server->listener, NULL, NULL);
    g_assert_cmpint(fd, >=, 0);
    gchar *request = ipc_read_line(fd, 4096);
    g_assert_nonnull(strstr(request, "list"));
    g_free(request);
    g_atomic_int_set(&server->started, 1);
    while (!g_atomic_int_get(&server->release)) g_usleep(1000);
    const gchar *reply = "{\"v\":1,\"ok\":true,\"places\":true,\"places_mounts\":[]}\n";
    ipc_write_all(fd, reply, strlen(reply));
    close(fd);
    return NULL;
}

static gboolean
close_places_idle(gpointer data)
{
    places_on_authorisation(data, FALSE);
    return G_SOURCE_REMOVE;
}

static gboolean
places_sentinel(gpointer data)
{
    *(gboolean *)data = TRUE;
    return G_SOURCE_REMOVE;
}

static void
test_places_blocked_list_does_not_block_or_revive(void)
{
    FNSyncProvider *self = g_object_new(fnsync_provider_get_type(), NULL);
    g_atomic_int_set(&self->sub_ctx->stop_flag, 1);
    gchar *path = fnsync_socket_path();
    struct sockaddr_un address = { .sun_family = AF_UNIX };
    g_strlcpy(address.sun_path, path, sizeof(address.sun_path));
    int listener = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    g_assert_cmpint(bind(listener, (struct sockaddr *)&address, sizeof(address)), ==, 0);
    g_assert_cmpint(listen(listener, 1), ==, 0);
    BlockedPlaces server = { listener, 0, 0 };
    GThread *peer = g_thread_new("blocked-places", blocked_places_reply, &server);
    self->places_authorised = TRUE;
    places_request_refresh(self, TRUE);
    gint64 limit = g_get_monotonic_time() + 2 * G_USEC_PER_SEC;
    while (!g_atomic_int_get(&server.started) && g_get_monotonic_time() < limit) {
        g_main_context_iteration(NULL, FALSE);
        g_usleep(1000);
    }
    g_assert_true(g_atomic_int_get(&server.started));
    GMount *mount = probe_new("/tmp/blocked-places");
    places_set_hidden(self->hidden, mount, TRUE);
    gboolean idle_ran = FALSE;
    g_idle_add(close_places_idle, self);
    g_idle_add(places_sentinel, &idle_ran);
    while (!idle_ran && g_get_monotonic_time() < limit) g_main_context_iteration(NULL, FALSE);
    g_assert_true(idle_ran);
    g_assert_false(g_atomic_int_get(&server.release));
    g_assert_false(g_mount_is_shadowed(mount));
    g_assert_false(self->places_authorised);
    g_atomic_int_set(&server.release, 1);
    g_thread_join(peer);
    while (self->places_inflight && g_get_monotonic_time() < limit) {
        g_main_context_iteration(NULL, FALSE);
        g_usleep(1000);
    }
    g_assert_false(self->places_inflight);
    g_assert_false(g_mount_is_shadowed(mount));
    g_assert_cmpuint(places_owned_size(self->hidden), ==, 0);
    g_object_unref(mount);
    g_object_unref(self);
    close(listener);
    unlink(path);
    g_free(path);
}

static void
test_places_socket_fixture(void)
{
    const gchar *signal = g_getenv("FNSYNC_PLACES_FIXTURE");
    if (!signal) {
        g_test_skip("FNSYNC_PLACES_FIXTURE is not set; this branch runs only under the driver");
        return;
    }
    socket_state.signal = signal;
    gchar *ready_path = g_build_filename(signal, "ready.json", NULL);
    gchar *ready = NULL;
    gint64 limit = g_get_monotonic_time() + 120 * G_USEC_PER_SEC;
    while (!ready && g_get_monotonic_time() < limit) {
        g_file_get_contents(ready_path, &ready, NULL, NULL);
        g_usleep(10000);
    }
    g_assert_nonnull(ready);
    const gchar *p = strstr(ready, "\"root\"");
    g_assert_nonnull(p); p = strchr(p, ':') + 1; places_skip_ws(&p);
    gchar *root_path = places_read_string(&p);
    g_assert_nonnull(root_path);
    socket_probe = probe_new(root_path);
    socket_foreign = probe_new("/tmp/foreign-usb");
    g_mount_shadow(socket_foreign);
    FNSyncProvider *self = g_object_new(fnsync_provider_get_type(), NULL);
    guint step = 0;
    while (step <= 4 && !socket_file_exists("abort") && g_get_monotonic_time() < limit) {
        while (g_main_context_iteration(NULL, FALSE)) {}
        const gchar *name = step == 0 ? "0-ready" : step == 1 ? "1-on" : step == 2 ? "2-off" : step == 3 ? "3-on" : "4-stop";
        gboolean expected = step == 1 || step == 3;
        gchar *ack_name = g_strdup_printf("ack-%s.json", name);
        gboolean available = step == 0 ? self->places_generation > 0 : socket_file_exists(ack_name);
        g_free(ack_name);
        if (available && self->places_authorised == expected && g_mount_is_shadowed(socket_probe) == expected
            && places_owned_size(self->hidden) == (expected ? 1u : 0u)) {
            g_assert_true(g_mount_is_shadowed(socket_foreign));
            g_assert_false(g_hash_table_contains(self->hidden->owned, socket_foreign));
            gchar *path = g_strdup_printf("%s/obs-native-%s.json", signal, name);
            gchar *temp = g_strconcat(path, ".tmp", NULL);
            gchar *body = g_strdup_printf("{\"shadowed\":[%s],\"owned\":[%u]}", expected ? "true" : "false", places_owned_size(self->hidden));
            g_assert_true(g_file_set_contents(temp, body, -1, NULL));
            g_assert_cmpint(rename(temp, path), ==, 0);
            g_free(body); g_free(temp); g_free(path);
            step++;
        }
        g_usleep(10000);
    }
    g_assert_cmpuint(step, ==, 5);
    g_object_unref(self);
    g_clear_object(&socket_probe);
    g_mount_unshadow(socket_foreign);
    g_assert_false(g_mount_is_shadowed(socket_foreign));
    g_clear_object(&socket_foreign);
    g_free(ready); g_free(ready_path); g_free(root_path);

}

typedef struct {
    int listener;
    SubContext *context;
    gint accepts;
    gint second_sent;
} ReconnectAfterTimeoutServer;

static gpointer
reconnect_after_timeout_server(gpointer data)
{
    ReconnectAfterTimeoutServer *s = data;
    int active_sub = -1;
    gint64 deadline = g_get_monotonic_time() + 8 * G_USEC_PER_SEC;
    while (!g_atomic_int_get(&s->context->stop_flag) && g_get_monotonic_time() < deadline) {
        struct pollfd pfd = { .fd = s->listener, .events = POLLIN, .revents = 0 };
        int ready = poll(&pfd, 1, 50);
        if (ready <= 0)
            continue;
        int client = accept(s->listener, NULL, NULL);
        if (client < 0)
            continue;
        gchar *req = ipc_read_line(client, 4096);
        if (g_strcmp0(req, "{\"v\":1,\"method\":\"list\"}\n") == 0) {
            const char *rep = "{\"v\":1,\"ok\":true,\"mounts\":[],\"places\":true,\"places_mounts\":[]}\n";
            (void)ipc_write_all(client, rep, strlen(rep));
            close(client);
            g_free(req);
            continue;
        }
        g_assert_cmpstr(req, ==, "{\"v\":1,\"method\":\"subscribe\"}\n");
        g_free(req);
        gint n = g_atomic_int_add(&s->accepts, 1) + 1;
        if (n == 1) {
            /* Connection 1: ACK, stay idle longer than SUBSCRIBER_POLL_MS so
             * subscriber_thread hits IPC_READ_TIMEOUT, then send places:false and EOF. */
            const char *ack1 = "{\"v\":1,\"ok\":true,\"revision\":\"1:1\",\"places\":true}\n";
            g_assert_true(ipc_write_all(client, ack1, strlen(ack1)));
            g_usleep(140 * 1000); /* > 2 * SUBSCRIBER_POLL_MS */
            const char *off = "{\"v\":1,\"event\":\"changes\",\"revision\":\"1:2\",\"places\":false}\n";
            g_assert_true(ipc_write_all(client, off, strlen(off)));
            close(client);
        } else {
            /* Connection 2: subscriber detected EOF after timeout and reconnected. */
            const char *ack2 = "{\"v\":1,\"ok\":true,\"revision\":\"2:1\",\"places\":true}\n";
            g_assert_true(ipc_write_all(client, ack2, strlen(ack2)));
            g_atomic_int_set(&s->second_sent, 1);
            active_sub = client;
            break;
        }
    }
    while (!g_atomic_int_get(&s->context->stop_flag))
        g_usleep(10 * 1000);
    if (active_sub >= 0)
        close(active_sub);
    return NULL;
}

static void
test_subscriber_timeout_then_eof_reconnects(void)
{
    gchar *path = fnsync_socket_path();
    struct sockaddr_un address = { .sun_family = AF_UNIX };
    g_assert_cmpuint(strlen(path), <, sizeof(address.sun_path));
    g_strlcpy(address.sun_path, path, sizeof(address.sun_path));
    int listener = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    g_assert_cmpint(listener, >=, 0);
    g_assert_cmpint(bind(listener, (struct sockaddr *)&address, sizeof(address)), ==, 0);
    g_assert_cmpint(listen(listener, 8), ==, 0);

    FNSyncProvider *provider = g_object_new(fnsync_provider_get_type(), NULL);
    /* Stop the provider's own background subscriber so this test drives one deterministically. */
    if (provider->sub_ctx) {
        g_atomic_int_set(&provider->sub_ctx->stop_flag, 1);
        g_clear_pointer(&provider->sub_ctx, sub_context_unref);
    }
    SubContext *context = sub_context_new(G_OBJECT(provider));
    ReconnectAfterTimeoutServer server = { .listener = listener, .context = context };
    GThread *peer = g_thread_new("reconnect-timeout-server", reconnect_after_timeout_server, &server);
    GThread *sub = g_thread_new("reconnect-timeout-sub", subscriber_thread, sub_context_ref(context));

    gint64 deadline = g_get_monotonic_time() + 5 * G_USEC_PER_SEC;
    while (g_get_monotonic_time() < deadline) {
        while (g_main_context_iteration(NULL, FALSE)) {}
        if (g_atomic_int_get(&server.second_sent) && provider->places_authorised)
            break;
        g_usleep(10 * 1000);
    }
    g_assert_cmpint(g_atomic_int_get(&server.accepts), ==, 2);
    g_assert_true(provider->places_authorised);

    g_atomic_int_set(&context->stop_flag, 1);
    g_thread_join(sub);
    g_thread_join(peer);
    gint64 drain_limit = g_get_monotonic_time() + 3 * G_USEC_PER_SEC;
    while (provider->places_inflight && g_get_monotonic_time() < drain_limit) {
        while (g_main_context_iteration(NULL, FALSE)) {}
        g_usleep(5 * 1000);
    }
    while (g_main_context_iteration(NULL, FALSE)) {}

    sub_context_unref(context);
    g_object_unref(provider);
    close(listener);
    g_assert_cmpint(unlink(path), ==, 0);
    g_free(path);
}

static void
release_menu_list(GList *menus)
{
    GPtrArray *weak_items = g_ptr_array_new_with_free_func(g_free);
    for (GList *m = menus; m; m = m->next) {
        NautilusMenu *submenu = NULL;
        g_object_get(m->data, "menu", &submenu, NULL);
        if (submenu) {
            GList *items = nautilus_menu_get_items(submenu);
            for (GList *l = items; l; l = l->next) {
                GWeakRef *weak = g_new0(GWeakRef, 1);
                g_weak_ref_init(weak, l->data);
                g_ptr_array_add(weak_items, weak);
            }
            g_list_free_full(items, g_object_unref);
            g_object_unref(submenu);
        }
    }
    g_list_free_full(menus, g_object_unref);
    for (guint i = 0; i < weak_items->len; i++) {
        GWeakRef *weak = g_ptr_array_index(weak_items, i);
        GObject *retained = g_weak_ref_get(weak);
        if (retained) {
            g_object_unref(retained);
            g_object_unref(retained);
        }
        g_weak_ref_clear(weak);
    }
    g_ptr_array_unref(weak_items);
}

static void
test_places_open_real_folder_menu(void)
{
    gchar *hub = fnsync_places_hub_dir();
    g_assert_nonnull(hub);
    g_assert_cmpint(g_mkdir_with_parents(hub, 0700), ==, 0);
    gchar *link_path = g_build_filename(hub, "FNDrive (10)", NULL);
    g_assert_cmpint(symlink("/home/demo/FNdrive", link_path), ==, 0);
    gchar *stray_path = g_build_filename(hub, "stray.txt", NULL);
    g_assert_true(g_file_set_contents(stray_path, "x", 1, NULL));

    FNSyncProvider *provider = g_object_new(fnsync_provider_get_type(), NULL);
    if (provider->sub_ctx) {
        g_atomic_int_set(&provider->sub_ctx->stop_flag, 1);
        g_clear_pointer(&provider->sub_ctx, sub_context_unref);
    }

    /* 1. Active on-demand directory opened via places alias -> OpenRealFolder + FNSync submenu. */
    GFile *gf_link = g_file_new_for_path(link_path);
    gchar *link_uri = g_file_get_uri(gf_link);
    g_object_unref(gf_link);
    EntryState *es_dir = g_new0(EntryState, 1);
    es_dir->uri = g_strdup(link_uri);
    es_dir->state = g_strdup("cached");
    es_dir->directory = TRUE;
    es_dir->progress = -1;
    es_dir->root = g_strdup("/home/demo/FNdrive");
    es_dir->rel_path = g_strdup("");
    g_hash_table_replace(provider->states, g_strdup(link_uri), es_dir);

    GObject *f_link = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(f_link, "uri", g_strdup(link_uri), g_free);
    g_object_set_data(f_link, "is_dir", GINT_TO_POINTER(1));
    GList one = { .data = f_link };
    GList *menus = build_menu_for_files(provider, &one);
    g_assert_cmpuint(g_list_length(menus), ==, 2);
    gchar *name = NULL;
    g_object_get(menus->data, "name", &name, NULL);
    g_assert_cmpstr(name, ==, "FNSync::OpenRealFolder");
    g_assert_cmpstr(g_object_get_data(G_OBJECT(menus->data), "fnsync-real-dir"), ==, "/home/demo/FNdrive");
    g_free(name);
    release_menu_list(menus);

    /* 2. Active on-demand regular file via alias -> opens parent real directory. */
    gchar *file_alias_path = g_build_filename(link_path, "docs", "note.txt", NULL);
    GFile *gf_file = g_file_new_for_path(file_alias_path);
    gchar *file_alias_uri = g_file_get_uri(gf_file);
    g_object_unref(gf_file);
    EntryState *es_file = g_new0(EntryState, 1);
    es_file->uri = g_strdup(file_alias_uri);
    es_file->state = g_strdup("online");
    es_file->directory = FALSE;
    es_file->progress = -1;
    es_file->root = g_strdup("/home/demo/FNdrive");
    es_file->rel_path = g_strdup("docs/note.txt");
    g_hash_table_replace(provider->states, g_strdup(file_alias_uri), es_file);
    GObject *f_file = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(f_file, "uri", g_strdup(file_alias_uri), g_free);
    g_object_set_data(f_file, "is_dir", GINT_TO_POINTER(0));
    GList one_file = { .data = f_file };
    menus = build_menu_for_files(provider, &one_file);
    g_assert_cmpuint(g_list_length(menus), ==, 2);
    g_assert_cmpstr(g_object_get_data(G_OBJECT(menus->data), "fnsync-real-dir"), ==, "/home/demo/FNdrive/docs");
    release_menu_list(menus);

    /* 3. Normal or paused task (not in provider->states) -> readlink fallback still offers OpenRealFolder. */
    g_hash_table_remove_all(provider->states);
    menus = build_menu_for_files(provider, &one);
    g_assert_cmpuint(g_list_length(menus), ==, 1);
    g_assert_cmpstr(g_object_get_data(G_OBJECT(menus->data), "fnsync-real-dir"), ==, "/home/demo/FNdrive");
    release_menu_list(menus);

    menus = build_menu_for_files(provider, &one_file);
    g_assert_cmpuint(g_list_length(menus), ==, 1);
    g_assert_cmpstr(g_object_get_data(G_OBJECT(menus->data), "fnsync-real-dir"), ==, "/home/demo/FNdrive/docs");
    release_menu_list(menus);

    /* 4. Real path, hub root, and stray file must NOT get OpenRealFolder. */
    GObject *f_real = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(f_real, "uri", g_strdup("file:///home/demo/FNdrive/docs/note.txt"), g_free);
    g_assert_null(places_real_folder_for_file((NautilusFileInfo *)f_real, NULL));

    GFile *gf_hub = g_file_new_for_path(hub);
    gchar *hub_uri = g_file_get_uri(gf_hub);
    g_object_unref(gf_hub);
    GObject *f_hub = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(f_hub, "uri", hub_uri, g_free);
    g_assert_null(places_real_folder_for_file((NautilusFileInfo *)f_hub, NULL));

    GFile *gf_stray = g_file_new_for_path(stray_path);
    gchar *stray_uri = g_file_get_uri(gf_stray);
    g_object_unref(gf_stray);
    GObject *f_stray = g_object_new(G_TYPE_OBJECT, NULL);
    g_object_set_data_full(f_stray, "uri", stray_uri, g_free);
    g_assert_null(places_real_folder_for_file((NautilusFileInfo *)f_stray, NULL));

    g_object_unref(f_stray);
    g_object_unref(f_hub);
    g_object_unref(f_real);
    g_object_unref(f_file);
    g_object_unref(f_link);
    g_object_unref(provider);
    g_free(file_alias_uri);
    g_free(file_alias_path);
    g_free(link_uri);

    g_assert_cmpint(unlink(stray_path), ==, 0);
    g_assert_cmpint(unlink(link_path), ==, 0);
    g_assert_cmpint(rmdir(hub), ==, 0);
    gchar *fnsync_dir = g_path_get_dirname(hub);
    g_assert_cmpint(rmdir(fnsync_dir), ==, 0);
    g_free(fnsync_dir);
    g_free(stray_path);
    g_free(link_path);
    g_free(hub);
}

static void
test_places_epoch_push_refreshes_without_transfer_spam(void)
{
    FNSyncProvider *provider = g_object_new(fnsync_provider_get_type(), NULL);
    if (provider->sub_ctx) {
        g_atomic_int_set(&provider->sub_ctx->stop_flag, 1);
        g_clear_pointer(&provider->sub_ctx, sub_context_unref);
    }
    provider->places_authorised = TRUE;
    provider->revision = g_strdup("42:1:0:0");
    provider->places_inflight = FALSE;

    /* Per-file transfer tick (same <pid>:<epoch>) must not spawn a list refresh. */
    PushMsg *tick = g_new0(PushMsg, 1);
    tick->self = g_object_ref(provider);
    tick->revision = g_strdup("42:1:0:1");
    on_push_idle(tick);
    g_assert_false(provider->places_inflight);

    /* Epoch change (mount registration / places publication) triggers an immediate refresh. */
    PushMsg *reg = g_new0(PushMsg, 1);
    reg->self = g_object_ref(provider);
    reg->revision = g_strdup("42:2:0:0");
    on_push_idle(reg);
    g_assert_true(provider->places_inflight);

    /* Drain the in-flight query thread cleanly before finalizing. */
    gint64 deadline = g_get_monotonic_time() + 5 * G_USEC_PER_SEC;
    while (provider->places_inflight && g_get_monotonic_time() < deadline) {
        while (g_main_context_iteration(NULL, FALSE)) {}
        g_usleep(5 * 1000);
    }
    g_assert_false(provider->places_inflight);
    g_object_unref(provider);
}

int
main(int argc, char **argv)
{
    g_test_init(&argc, &argv, NULL);
    test_runtime = g_dir_make_tmp("fnsync-native-test-XXXXXX", NULL);
    g_assert_nonnull(test_runtime);
    if (!g_getenv("FNSYNC_PLACES_FIXTURE")) {
        g_setenv("XDG_RUNTIME_DIR", test_runtime, TRUE);
        g_setenv("XDG_CONFIG_HOME", test_runtime, TRUE);
        g_setenv("XDG_DATA_HOME", test_runtime, TRUE);
    }
    g_setenv("LANGUAGE", "en", TRUE);
    g_test_add_data_func("/native/disconnected/poll", GINT_TO_POINTER(JOB_POLL), test_worker_disconnected);
    g_test_add_data_func("/native/disconnected/apply", GINT_TO_POINTER(JOB_APPLY), test_worker_disconnected);
    g_test_add_data_func("/native/disconnected/activate", GINT_TO_POINTER(JOB_ACTIVATE), test_worker_disconnected);
    g_test_add_data_func("/native/disconnected/status", GINT_TO_POINTER(JOB_FLUSH), test_worker_disconnected);
    g_test_add_func("/native/subscriber/dropped-ack", test_subscriber_dropped_ack);
    g_test_add_func("/native/subscriber/timeout-then-eof-reconnects", test_subscriber_timeout_then_eof_reconnects);
    g_test_add_func("/native/emblems/names", test_emblem_names);
    g_test_add_func("/native/emblems/icons-exist", test_every_emblem_has_an_icon);
    g_test_add_func("/native/emblems/download-refresh", test_download_refreshes_the_rendered_emblem);
    g_test_add_func("/native/emblems/phase-activity", test_indeterminate_phases_animate_and_stop_after_publication);
    g_test_add_func("/native/properties/known-zero-size", test_zero_size_property_refreshes_when_size_becomes_known);
    g_test_add_func("/native/emblems/indeterminate-progress", test_indeterminate_progress_does_not_invalidate_file_info);
    g_test_add_func("/native/delete/capability-preview", test_delete_capability_is_explicit_and_preview_counts_decode);
    g_test_add_func("/native/delete/c12-batches-513", test_fix026_c12_batches_split_513_short_uris_into_512_and_1);
    g_test_add_func("/native/delete/c12-request-shapes", test_fix026_c12_batch_request_shapes_fit_both_limits);
    g_test_add_func("/native/delete/c12-overlong-entry", test_fix026_c12_overlong_single_uri_is_refused);
    g_test_add_func("/native/delete/c12-copy-delete-allowed", test_fix026_c12_entry_state_copy_carries_delete_allowed);
    g_test_add_func("/native/delete/c13-partial-failure", test_fix026_c13_delete_partial_failure_stops_later_batches);
    g_test_add_func("/native/delete/c13-menu-states-release", test_fix026_c13_menu_delete_survives_states_release);

    g_test_add_func("/native/places/ownership", test_places_ownership);
    g_test_add_func("/native/places/release", test_places_release_all_returns_every_count);
    g_test_add_func("/native/places/last-reference", test_places_apply_keeps_the_last_reference_until_notified);
    g_test_add_func("/native/places/parsing", test_places_frame_parsing);
    g_test_add_func("/native/places/escapes", test_places_parse_escapes);
    g_test_add_func("/native/places/authorisation", test_places_authorisation_toggle);
    g_test_add_func("/native/places/topology", test_places_repeated_refresh_and_replaced_mount);
    g_test_add_func("/native/places/blocked-list", test_places_blocked_list_does_not_block_or_revive);
    g_test_add_func("/native/places/open-real-folder", test_places_open_real_folder_menu);
    g_test_add_func("/native/places/epoch-push-refreshes", test_places_epoch_push_refreshes_without_transfer_spam);
    g_test_add_func("/native/places/socket", test_places_socket_fixture);
    int result = g_test_run();
    g_assert_cmpint(rmdir(test_runtime), ==, 0);
    g_free(test_runtime);
    return result;
}
