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
    # H-14: normalize the URI once through Gio.File so lookup, generate and
    # save all use the identical encoded form; a raw path with spaces, %, #
    # or non-ASCII is never double-encoded.
    try:
        uri = Gio.File.new_for_uri(item["uri"]).get_uri()
    except (GLib.Error, TypeError, ValueError):
        continue
    mtime = item["mtime"]
    try:
        missing = [(factory, pixels) for factory, pixels in zip(factories, (128, 256, 512, 1024))
                   if not factory.lookup(uri, mtime)]
        if not missing:
            continue
        guessed, _ = Gio.content_type_guess(item["name"], None)
        mime = Gio.content_type_get_mime_type(guessed)
        if mime is None:
            continue
        thumbnail = factories[-1].generate_thumbnail(uri, mime, None)
        if thumbnail is None:
            continue
        for factory, pixels in missing:
            width, height = thumbnail.get_width(), thumbnail.get_height()
            if max(width, height) == 0:
                continue
            ratio = min(1.0, pixels / max(width, height))
            try:
                scaled = thumbnail.scale_simple(max(1, round(width * ratio)),
                                                max(1, round(height * ratio)),
                                                GdkPixbuf.InterpType.BILINEAR)
            except OverflowError:
                continue
            if scaled is None:
                continue
            factory.save_thumbnail(scaled, uri, mtime, None)
        generated += 1
    except GLib.Error:
        continue  # A later folder visit retries failed previews; one item
        # failing never stops the rest of the directory.
print(json.dumps({"checked": len(items), "generated": generated}))
