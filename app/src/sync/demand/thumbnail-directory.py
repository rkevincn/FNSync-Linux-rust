"""Generate the current directory's thumbnails without changing sync cache state."""
import json
import sys

try:
    import gi
    gi.require_version("GnomeDesktop", "4.0")
    from gi.repository import GnomeDesktop, Gio, GLib, GdkPixbuf
except (ImportError, ValueError):
    sys.exit(0)  # Other desktops retain their own thumbnailer behavior.

items = json.load(sys.stdin)
factories = [GnomeDesktop.DesktopThumbnailFactory.new(size) for size in (
    GnomeDesktop.DesktopThumbnailSize.NORMAL,
    GnomeDesktop.DesktopThumbnailSize.LARGE,
    GnomeDesktop.DesktopThumbnailSize.XLARGE,
    GnomeDesktop.DesktopThumbnailSize.XXLARGE,
)]
generated = 0
for item in items:
    uri, mtime = item["uri"], item["mtime"]
    missing = [(factory, pixels) for factory, pixels in zip(factories, (128, 256, 512, 1024))
               if not factory.lookup(uri, mtime)]
    if not missing:
        continue
    mime, _ = Gio.content_type_guess(item["name"], None)
    mime = Gio.content_type_get_mime_type(mime)
    try:
        thumbnail = factories[-1].generate_thumbnail(uri, mime, None)
        if thumbnail is None:
            continue
        for factory, pixels in missing:
            width, height = thumbnail.get_width(), thumbnail.get_height()
            ratio = min(1.0, pixels / max(width, height))
            scaled = thumbnail.scale_simple(max(1, round(width * ratio)),
                                            max(1, round(height * ratio)),
                                            GdkPixbuf.InterpType.BILINEAR)
            factory.save_thumbnail(scaled, uri, mtime, None)
        generated += 1
    except GLib.Error:
        continue  # A later folder visit retries failed previews.
print(json.dumps({"checked": len(items), "generated": generated}))
