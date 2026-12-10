/* SPDX-License-Identifier: GPL-3.0-only
 * Exercise the native extension's real IPC error paths without a desktop.
 */
#define nautilus_file_info_get_uri test_file_get_uri
#define nautilus_file_info_add_emblem test_file_add_emblem
#define nautilus_file_info_add_string_attribute test_file_add_attribute
#define nautilus_file_info_invalidate_extension_info test_file_invalidate
#include "fnsync-nautilus.c"

/* This public API is only needed by the test's standalone menu inspection. */
GList *nautilus_menu_get_items(NautilusMenu *menu);

/* A FileInfo transport double keeps the test on the real provider callbacks.
 * Invalidation clears the rendered emblem and asks the provider to fill it,
 * just as Nautilus does when extension info is invalidated. */
static FNSyncProvider *render_provider;
char *test_file_get_uri(NautilusFileInfo *file) {
    return g_strdup(g_object_get_data(G_OBJECT(file), "uri"));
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

int
main(int argc, char **argv)
{
    g_test_init(&argc, &argv, NULL);
    test_runtime = g_dir_make_tmp("fnsync-native-test-XXXXXX", NULL);
    g_assert_nonnull(test_runtime);
    g_setenv("XDG_RUNTIME_DIR", test_runtime, TRUE);
    g_setenv("XDG_CONFIG_HOME", test_runtime, TRUE);
    g_setenv("LANGUAGE", "en", TRUE);
    g_test_add_data_func("/native/disconnected/poll", GINT_TO_POINTER(JOB_POLL), test_worker_disconnected);
    g_test_add_data_func("/native/disconnected/apply", GINT_TO_POINTER(JOB_APPLY), test_worker_disconnected);
    g_test_add_data_func("/native/disconnected/activate", GINT_TO_POINTER(JOB_ACTIVATE), test_worker_disconnected);
    g_test_add_data_func("/native/disconnected/status", GINT_TO_POINTER(JOB_FLUSH), test_worker_disconnected);
    g_test_add_func("/native/subscriber/dropped-ack", test_subscriber_dropped_ack);
    g_test_add_func("/native/emblems/names", test_emblem_names);
    g_test_add_func("/native/emblems/icons-exist", test_every_emblem_has_an_icon);
    g_test_add_func("/native/emblems/download-refresh", test_download_refreshes_the_rendered_emblem);
    g_test_add_func("/native/emblems/phase-activity", test_indeterminate_phases_animate_and_stop_after_publication);
    g_test_add_func("/native/properties/known-zero-size", test_zero_size_property_refreshes_when_size_becomes_known);
    g_test_add_func("/native/emblems/indeterminate-progress", test_indeterminate_progress_does_not_invalidate_file_info);
    g_test_add_func("/native/delete/capability-preview", test_delete_capability_is_explicit_and_preview_counts_decode);
    int result = g_test_run();
    g_assert_cmpint(rmdir(test_runtime), ==, 0);
    g_free(test_runtime);
    return result;
}
