"""Display the NAS login page in an isolated native WebKit window."""
import sys
from urllib.parse import urlsplit

import gi

gi.require_version("Gtk", "3.0")
gi.require_version("WebKit2", "4.1")
from gi.repository import Gio, Gtk, WebKit2

title, language = sys.argv[1:3]
theme_mode = sys.argv[3] if len(sys.argv) > 3 else "system"
# The URL arrives over stdin (one line) so it never shows in /proc cmdline.
url = sys.stdin.readline().strip()
origin = urlsplit(url)
if origin.scheme != "http" or origin.hostname != "127.0.0.1" or not origin.port:
    sys.exit(1)
if not Gtk.init_check()[0]:
    sys.exit(1)
settings = Gtk.Settings.get_default()
if settings is not None and theme_mode in ("dark", "light"):
    settings.set_property("gtk-application-prefer-dark-theme", theme_mode == "dark")
window = Gtk.Window(title=title)
window.set_default_size(800, 600)
window.set_position(Gtk.WindowPosition.CENTER)
context = WebKit2.WebContext.new_ephemeral()
web = WebKit2.WebView.new_with_context(context)
box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL)
box.pack_end(web, True, True, 0)
window.add(box)


def decide_policy(_web, decision, kind):
    if kind not in (WebKit2.PolicyDecisionType.NAVIGATION_ACTION,
                    WebKit2.PolicyDecisionType.NEW_WINDOW_ACTION):
        return False
    try:
        candidate = urlsplit(decision.get_navigation_action().get_request().get_uri())
        allowed = (candidate.scheme, candidate.hostname, candidate.port) == (origin.scheme, origin.hostname, origin.port)
    except ValueError:
        allowed = False
    if not allowed:
        decision.ignore()
        return True
    return False


def load_failed(_web, _event, _uri, error):
    if error.matches(WebKit2.NetworkError.quark(), WebKit2.NetworkError.CANCELLED):
        return False
    if getattr(window, "failure_bar", None):
        window.failure_bar.destroy()
    messages = {
        "zh-CN": ("无法打开 NAS 登录页", "在浏览器中查看"),
        "ja": ("NAS のログイン画面を開けません", "ブラウザーで確認"),
        "en": ("Could not open the NAS sign-in page", "View in browser"),
    }
    message, action = messages.get(language, messages["en"])
    bar = Gtk.InfoBar()
    bar.set_message_type(Gtk.MessageType.ERROR)
    # Show only the origin (no query) so a token in the URL is never printed.
    safe_origin = origin.geturl() if origin.query else origin._replace(query="").geturl()
    label = Gtk.Label(label=message + "\n" + safe_origin)
    label.set_line_wrap(True)
    label.set_selectable(True)
    bar.get_content_area().add(label)
    bar.add_button(action, Gtk.ResponseType.OK)
    bar.connect("response", lambda *_: Gio.AppInfo.launch_default_for_uri(url, None))
    box.pack_start(bar, False, False, 0)
    window.failure_bar = bar
    bar.show_all()
    return False


web.connect("load-failed", load_failed)
web.connect("decide-policy", decide_policy)
window.connect("destroy", Gtk.main_quit)
web.load_uri(url)
window.show_all()
Gtk.main()
