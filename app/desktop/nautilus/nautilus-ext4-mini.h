/* SPDX-License-Identifier: GPL-3.0-only
 *
 * nautilus-ext4-mini.h — Minimal ABI-compatible Nautilus 4 extension declarations.
 *
 * Allows compiling libfnsync-nautilus.so on systems with libnautilus-extension4
 * and GLib/GIO dev headers even when libnautilus-extension-dev is absent.
 * Interfaces and constructors verified against libnautilus-extension.so.4 (GNOME 43–50).
 */

#ifndef FNSYNC_NAUTILUS_EXT4_MINI_H
#define FNSYNC_NAUTILUS_EXT4_MINI_H

#include <glib-object.h>
#include <gio/gio.h>

G_BEGIN_DECLS

typedef struct _NautilusFileInfo                NautilusFileInfo;
typedef struct _NautilusMenu                    NautilusMenu;
typedef struct _NautilusMenuItem                NautilusMenuItem;
typedef struct _NautilusMenuProvider            NautilusMenuProvider;
typedef struct _NautilusInfoProvider            NautilusInfoProvider;
typedef struct _NautilusColumn                  NautilusColumn;
typedef struct _NautilusColumnProvider          NautilusColumnProvider;
typedef struct _NautilusPropertiesModel         NautilusPropertiesModel;
typedef struct _NautilusPropertiesItem          NautilusPropertiesItem;
typedef struct _NautilusPropertiesModelProvider NautilusPropertiesModelProvider;
typedef struct _NautilusOperationHandle         NautilusOperationHandle;

typedef enum {
    NAUTILUS_OPERATION_COMPLETE = 0,
    NAUTILUS_OPERATION_FAILED = 1,
    NAUTILUS_OPERATION_IN_PROGRESS = 2,
} NautilusOperationResult;

#define NAUTILUS_TYPE_MENU_PROVIDER             (nautilus_menu_provider_get_type())
#define NAUTILUS_TYPE_INFO_PROVIDER             (nautilus_info_provider_get_type())
#define NAUTILUS_TYPE_COLUMN_PROVIDER           (nautilus_column_provider_get_type())
#define NAUTILUS_TYPE_PROPERTIES_MODEL_PROVIDER (nautilus_properties_model_provider_get_type())
#define NAUTILUS_TYPE_PROPERTIES_ITEM           (nautilus_properties_item_get_type())

typedef struct _NautilusMenuProviderInterface {
    GTypeInterface g_iface;
    GList *(*get_file_items)(NautilusMenuProvider *provider, GList *files);
    GList *(*get_background_items)(NautilusMenuProvider *provider, NautilusFileInfo *current_folder);
} NautilusMenuProviderInterface;

typedef struct _NautilusInfoProviderInterface {
    GTypeInterface g_iface;
    NautilusOperationResult (*update_file_info)(
        NautilusInfoProvider     *provider,
        NautilusFileInfo         *file,
        GClosure                 *update_complete,
        NautilusOperationHandle **handle);
    void (*cancel_update)(
        NautilusInfoProvider    *provider,
        NautilusOperationHandle *handle);
} NautilusInfoProviderInterface;

typedef struct _NautilusColumnProviderInterface {
    GTypeInterface g_iface;
    GList *(*get_columns)(NautilusColumnProvider *provider);
} NautilusColumnProviderInterface;

typedef struct _NautilusPropertiesModelProviderInterface {
    GTypeInterface g_iface;
    GList *(*get_models)(NautilusPropertiesModelProvider *provider, GList *files);
} NautilusPropertiesModelProviderInterface;

GType nautilus_menu_provider_get_type             (void);
GType nautilus_info_provider_get_type             (void);
GType nautilus_column_provider_get_type           (void);
GType nautilus_properties_model_provider_get_type (void);
GType nautilus_file_info_get_type                 (void);
GType nautilus_properties_item_get_type           (void);

char     *nautilus_file_info_get_uri                 (NautilusFileInfo *file_info);
gboolean  nautilus_file_info_is_directory            (NautilusFileInfo *file_info);
void      nautilus_file_info_add_emblem              (NautilusFileInfo *file_info,
                                                      const char       *emblem_name);
void      nautilus_file_info_add_string_attribute    (NautilusFileInfo *file_info,
                                                      const char       *attribute_name,
                                                      const char       *value);
void      nautilus_file_info_invalidate_extension_info (NautilusFileInfo *file_info);
GList    *nautilus_file_info_list_copy               (GList            *files);
void      nautilus_file_info_list_free               (GList            *files);

NautilusMenu     *nautilus_menu_new                  (void);
void              nautilus_menu_append_item          (NautilusMenu     *menu,
                                                      NautilusMenuItem *item);
NautilusMenuItem *nautilus_menu_item_new             (const char       *name,
                                                      const char       *label,
                                                      const char       *tip,
                                                      const char       *icon);
void              nautilus_menu_item_set_submenu     (NautilusMenuItem *item,
                                                      NautilusMenu     *menu);
void              nautilus_menu_provider_emit_items_updated_signal (NautilusMenuProvider *provider);

NautilusColumn *nautilus_column_new (const char *name,
                                     const char *attribute,
                                     const char *label,
                                     const char *description);

NautilusPropertiesItem  *nautilus_properties_item_new  (const char *name,
                                                        const char *value);
NautilusPropertiesModel *nautilus_properties_model_new (const char *title,
                                                        GListModel *model);

G_END_DECLS

#endif /* FNSYNC_NAUTILUS_EXT4_MINI_H */
