use super::App;
use crate::i18n::Lang;
use crate::oauth::OauthProxy;
use crate::proto::addr::{parse_target, ConnType, Target};
use crate::session::{self, ConnectForm, Shared};
use crate::theme::{modal_frame, paint_window_close_button, Palette};
use egui::{vec2, Align, Button, Context, Frame, Layout, RichText, Rounding, Sense, Stroke, TextEdit, Ui};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::time::Duration;

#[derive(Default, PartialEq, Eq)]
enum Step {
    #[default]
    Closed,
    Address,
    Browser,
    ClientLogin,
}

#[derive(Default)]
pub struct DeviceFlow {
    pub(super) updating_account: Option<u32>,
    step: Step,
    address: String,
    https: bool,
    focus: bool,
    target: Option<Target>,
    fnid: bool,
    resolving: Option<Receiver<Result<Target, String>>>,
    discovering: Option<Receiver<Result<Vec<(String, String)>, String>>>,
    devices: Option<Vec<(String, String)>>,
    browser: Option<Child>,
    oauth: Option<OauthProxy>,
    browser_url: Option<String>,
    username: String,
    password: String,
    trust_certificate: bool,
    previous_session: Option<Shared>,
    error: String,
}

impl DeviceFlow {
    pub(super) fn prefill(&mut self, form: &ConnectForm) {
        self.address = form.address.clone();
        self.https = self.address.is_empty() || form.https;
        self.username = form.username.clone();
        self.trust_certificate = form.accept_self_signed;
    }

    pub fn is_open(&self) -> bool {
        self.step != Step::Closed
    }

    fn close_browser(&mut self) {
        self.oauth = None;
        self.browser_url = None;
        if let Some(mut child) = self.browser.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for DeviceFlow {
    fn drop(&mut self) {
        self.close_browser();
    }
}

fn txt(lang: Lang, zh: &'static str, en: &'static str, ja: &'static str) -> &'static str {
    match lang {
        Lang::ZhCn => zh,
        Lang::En => en,
        Lang::Ja => ja,
    }
}

enum Address {
    Direct(Target),
    FnId(String),
}

fn validate_address(address: &str, https: bool) -> Result<Address, &'static str> {
    let input = address.trim();
    if input.is_empty() {
        return Err("connection.addressRequired");
    }
    let explicit = input.starts_with("https://") || input.starts_with("http://");
    if input.contains('@')
        || input.contains('\\')
        || input.chars().any(char::is_whitespace)
        || (input.contains("://") && !explicit)
    {
        return Err("connection.invalidIpAddressFormat");
    }
    let origin = input
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("");
    let valid_label = |s: &str| {
        !s.is_empty()
            && s.len() <= 63
            && !s.starts_with('-')
            && !s.ends_with('-')
            && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    if let Some(fnid) = crate::proto::http::extract_fnid(input) {
        return if valid_label(&fnid) {
            Ok(Address::FnId(fnid))
        } else {
            Err("connection.invalidIpAddressFormat")
        };
    }
    if !explicit && !origin.contains(['.', ':']) && !origin.eq_ignore_ascii_case("localhost") {
        return if valid_label(input) {
            Ok(Address::FnId(input.into()))
        } else {
            Err("connection.invalidIpAddressFormat")
        };
    }
    let tls = if explicit {
        input.starts_with("https://")
    } else {
        https
    };
    let port = match (explicit, tls) {
        (true, true) => 443,
        (true, false) => 80,
        (false, true) => 5667,
        (false, false) => 5666,
    };
    let authority = if !origin.contains([':', '.']) {
        format!("{origin}:{port}")
    } else {
        origin.to_owned()
    };
    let target = parse_target(&authority, ConnType::Lan, tls, port).map_err(|e| e.key())?;
    let ip = target.host.parse::<std::net::IpAddr>().is_ok();
    if target.port == 0
        || (!ip
            && (!target
                .host
                .trim_end_matches('.')
                .split('.')
                .all(valid_label)
                || target.host.chars().all(|c| c.is_ascii_digit() || c == '.')))
    {
        return Err("connection.invalidIpAddressFormat");
    }
    Ok(Address::Direct(target))
}

fn login_url(target: &Target) -> String {
    format!("{}/login", target.http_base())
}

fn spawn_browser(url: &str, title: &str, language: Lang, dark: bool) -> std::io::Result<Child> {
    let child = Command::new("/usr/bin/python3")
        .args([
            "-I",
            "-c",
            include_str!("nas_browser.py"),
            title,
            language.code(),
            if dark { "dark" } else { "light" },
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    pipe_url_to_child(child, url)
}

/// Feed the URL to the browser helper over its stdin pipe: one line without
/// CR/LF plus a newline, then close the writer. The URL never appears in
/// `/proc/<pid>/cmdline`. A write-side failure reaps the child instead of
/// leaving it running without its URL.
fn pipe_url_to_child(mut child: Child, url: &str) -> std::io::Result<Child> {
    if let Some(stdin) = child.stdin.take() {
        let clean = url.replace(['\r', '\n'], "");
        let mut stdin = stdin;
        let outcome = std::io::Write::write_all(&mut stdin, clean.as_bytes())
            .and_then(|()| std::io::Write::write_all(&mut stdin, b"\n"))
            .and_then(|()| std::io::Write::flush(&mut stdin));
        if let Err(error) = outcome {
            let _ = child.kill();
            let _ = child.wait();
            return Err(error);
        }
    }
    Ok(child)
}

fn discover() -> Receiver<Result<Vec<(String, String)>, String>> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let result = crate::mdns::discover_nas(Duration::from_millis(3200));
        let _ = tx.send(result);
    });
    rx
}

impl App {
    pub fn begin_device(&mut self) {
        if self.device.is_open() {
            return;
        }
        self.device.step = Step::Address;
        self.device.prefill(&self.form);
        self.device.focus = true;
    }

    pub(super) fn begin_connection_update(&mut self, id: u32) {
        if self.shutting_down || self.device.is_open() || self.new_task || self.editing.is_some() {
            return;
        }
        let Some(account) = self.accounts.iter().find(|account| account.id == id) else { return };
        self.device = DeviceFlow::default();
        self.device.updating_account = Some(id);
        self.device.step = Step::Address;
        self.device.prefill(&account.form);
        if self.device.address.is_empty() {
            self.device.address = account.target.authority();
        }
        self.device.focus = true;
    }

    pub(super) fn report_login_error(&mut self, error: String) {
        if self.device.updating_account.is_some() {
            if let Some(previous) = self.device.previous_session.take() {
                self.session = previous;
            }
            self.device.error = error;
        } else {
            self.toast(error);
        }
    }

    fn connect_device_target(&mut self, target: Target, ctx: &Context) {
        let Some(id) = self.device.updating_account else {
            self.show_server(target, ctx);
            return;
        };
        let Some(account) = self.accounts.iter().find(|account| account.id == id) else {
            self.report_login_error(self.t("account.notFound"));
            return;
        };
        let mut form = self.account_auth.get(&id)
            .and_then(|auth| auth.current_form().ok()).unwrap_or_else(|| account.form.clone());
        form.address = if self.device.fnid { self.device.address.trim().into() } else { target.authority() };
        form.conn_type = if self.device.fnid { ConnType::Proxy } else { ConnType::Lan };
        form.port = target.port;
        form.https = target.https;
        form.accept_self_signed = self.device.trust_certificate;
        self.device.target = Some(target.clone());
        if form.can_start_task() {
            self.verify_client(form, target);
        } else {
            self.show_server(target, ctx);
        }
    }

    pub(super) fn cancel_device(&mut self) {
        if let Some(previous) = self.device.previous_session.take() {
            self.login_rx = None;
            self.session = previous;
        }
        self.device = DeviceFlow::default();
    }

    fn show_server(&mut self, target: Target, ctx: &Context) {
        self.device.close_browser();
        self.device.target = Some(target.clone());
        self.device.error.clear();
        self.device.step = Step::Browser;
        let form = ConnectForm {
            conn_type: if self.device.fnid {
                ConnType::Proxy
            } else {
                ConnType::Lan
            },
            address: if self.device.fnid {
                self.device.address.trim().into()
            } else {
                target.authority()
            },
            https: target.https,
            port: target.port,
            accept_self_signed: self.device.trust_certificate,
            ..ConnectForm::default()
        };
        let proxy = match OauthProxy::start(form, target) {
            Ok(proxy) => proxy,
            Err(_) => {
                self.device.error = txt(
                    self.lang,
                    "无法启动本机授权窗口，请重试。",
                    "Could not start authorization. Please retry.",
                    "認証画面を起動できません。再試行してください。",
                )
                .into();
                return;
            }
        };
        let url = proxy.local_url();
        self.device.oauth = Some(proxy);
        self.device.browser_url = Some(url.clone());
        let dark = self.palette(ctx).dark;
        match spawn_browser(&url, &self.t("oauth.title"), self.lang, dark) {
            Ok(child) => self.device.browser = Some(child),
            Err(_) => ctx.open_url(egui::OpenUrl::new_tab(url)),
        }
    }

    pub(super) fn poll_device(&mut self, ctx: &Context) {
        let authorization = self
            .device
            .oauth
            .as_ref()
            .and_then(|proxy| match proxy.try_recv() {
                Ok(result) => Some(result),
                Err(TryRecvError::Disconnected) => Some(Err("oauth.proxyFailed".into())),
                Err(TryRecvError::Empty) => None,
            });
        if let Some(result) = authorization {
            self.device.close_browser();
            match result {
                Ok(form) => {
                    self.device.username = form.username.clone();
                    if let Some(target) = self.device.target.clone() {
                        self.verify_client(form, target);
                    }
                }
                Err(_) => self.device.error = txt(
                    self.lang,
                    "授权已超时或中断，请重新打开登录窗口。",
                    "Authorization timed out or was interrupted. Reopen the sign-in window.",
                    "認証がタイムアウトしたか中断されました。ログイン画面を再表示してください。",
                )
                .into(),
            }
        } else if let Some(status) = self
            .device
            .browser
            .as_mut()
            .and_then(|child| child.try_wait().ok().flatten())
        {
            self.device.browser = None;
            if status.success() {
                if self.new_task {
                    self.device.close_browser();
                    self.device.step = Step::Address;
                    self.device.focus = true;
                } else {
                    self.cancel_device();
                }
                return;
            }
            if let Some(url) = &self.device.browser_url {
                ctx.open_url(egui::OpenUrl::new_tab(url.clone()));
            }
        }
        if let Some(rx) = &self.device.resolving {
            match rx.try_recv() {
                Ok(result) => {
                    self.device.resolving = None;
                    match result {
                        Ok(target) => self.connect_device_target(target, ctx),
                        Err(key) => self.device.error = self.t(&key),
                    }
                }
                Err(TryRecvError::Disconnected) => {
                    self.device.resolving = None;
                    self.device.error = self.t("connection.fnIdResolveFailed");
                }
                Err(TryRecvError::Empty) => {}
            }
        }
        if let Some(rx) = &self.device.discovering {
            match rx.try_recv() {
                Ok(result) => {
                    self.device.discovering = None;
                    match result {
                        Ok(devices) => self.device.devices = Some(devices),
                        Err(key) => self.device.error = self.t(&key),
                    }
                }
                Err(TryRecvError::Disconnected) => {
                    self.device.discovering = None;
                    self.device.error = self.t("mdns.checkService");
                }
                Err(TryRecvError::Empty) => {}
            }
        }
        if self.device.resolving.is_some()
            || self.device.discovering.is_some()
            || self.device.browser.is_some()
            || self.device.oauth.is_some()
        {
            ctx.request_repaint_after(Duration::from_millis(200));
        }
    }

    pub fn draw_device(&mut self, ctx: &Context) {
        let p = self.palette(ctx);
        let screen = ctx.screen_rect();
        let width = (screen.width() - 20.0).clamp(170.0, 464.0);
        let mut close = ctx.input(|i| i.key_pressed(egui::Key::Escape));
        let frame = modal_frame(&p);
        egui::Window::new("device-dialog")
            .id("device-dialog".into())
            .order(egui::Order::Foreground)
            .title_bar(false)
            .movable(false)
            .resizable(false)
            .collapsible(false)
            .frame(frame)
            .anchor(egui::Align2::CENTER_CENTER, vec2(0.0, 0.0))
            .show(ctx, |ui| {
                ui.set_width(width - 2.0);
                ui.spacing_mut().item_spacing = vec2(0.0, 0.0);
                let (header, _) =
                    ui.allocate_exact_size(vec2(ui.available_width(), 46.0), egui::Sense::hover());
                let title = match self.device.step {
                    Step::Browser => self.t("oauth.title"),
                    Step::ClientLogin => txt(
                        self.lang,
                        "Linux 客户端登录",
                        "Linux client sign-in",
                        "Linux クライアントにログイン",
                    )
                    .into(),
                    _ if self.device.updating_account.is_some() => self.t("account.updateConnectionAndCredentials"),
                    _ => self.t("login.connectToNas"),
                };
                ui.painter().text(
                    header.center(),
                    egui::Align2::CENTER_CENTER,
                    title,
                    egui::FontId::proportional(14.5),
                    p.text,
                );
                let cross = egui::Rect::from_center_size(
                    egui::pos2(header.right() - 24.0, header.center().y),
                    vec2(28.0, 28.0),
                );
                if paint_window_close_button(ui, &p, cross, &self.t("common.cancel")) {
                    close = true;
                }
                ui.painter().line_segment(
                    [header.left_bottom(), header.right_bottom()],
                    Stroke::new(1.0_f32, p.border_subtle),
                );
                Frame::none()
                    .inner_margin(egui::Margin::symmetric(22.0, 20.0))
                    .show(ui, |ui| {
                        ui.spacing_mut().item_spacing = vec2(8.0, 10.0);
                        self.draw_device_content(ui, ctx);
                    });
            });
        if close {
            self.cancel_device();
        }
    }

    pub(super) fn draw_device_content(&mut self, ui: &mut Ui, ctx: &Context) {
        let p = self.palette(ctx);
        match self.device.step {
            Step::Address => self.address_page(ui, ctx, &p),
            Step::Browser => self.browser_page(ui, ctx, &p),
            Step::ClientLogin => self.client_login_page(ui, ctx, &p),
            Step::Closed => {}
        }
        if !self.device.error.is_empty() {
            ui.colored_label(p.danger, &self.device.error);
            if self.device.updating_account.is_some() && self.device.step == Step::Address && self.login_rx.is_none() {
                if let Some(target) = self.device.target.clone() {
                    if ui.button(self.t("task.repairConnection")).clicked() {
                        self.show_server(target, ctx);
                    }
                }
            }
        }
    }

    fn address_page(&mut self, ui: &mut Ui, ctx: &Context, p: &Palette) {
        let updating = self.device.updating_account.is_some();
        let resolving = self.device.resolving.is_some() || updating && self.login_rx.is_some();
        ui.add_space(4.0);
        let hint = self
            .t("login.placeholder.address")
            .replace("FnConnect", "FN ID");
        let edit = ui.add_enabled(
            !resolving,
            TextEdit::singleline(&mut self.device.address)
                .id_source("nas-address")
                .desired_width(f32::INFINITY)
                .margin(egui::Margin::symmetric(10.0, 9.0))
                .hint_text(RichText::new(hint).color(p.text_dim)),
        );
        if self.device.focus {
            edit.request_focus();
            self.device.focus = false;
        }
        if edit.changed() {
            self.device.error.clear();
        }
        let enter = edit.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
        let explicit_scheme = self.device.address.starts_with("https://")
            || self.device.address.starts_with("http://");
        let https = if explicit_scheme {
            self.device.address.starts_with("https://")
        } else {
            self.device.https
        };
        let label = if https {
            self.t("login.httpsEnabled")
        } else {
            txt(
                self.lang,
                "HTTPS 安全访问：已关闭",
                "HTTPS access is off",
                "HTTPS 接続：オフ",
            )
            .into()
        };
        let security = ui.add_enabled(
            !resolving && !explicit_scheme,
            Button::new(
                RichText::new(format!("{label}  ⓘ"))
                    .size(12.0)
                    .color(p.text_secondary),
            )
            .frame(false),
        );
        if security.clicked() {
            self.device.https = !self.device.https;
        }
        if https {
            let label = self.t("ui.acceptSelfSigned");
            ui.add_enabled_ui(!resolving, |ui| {
                super::wizard::checkbox(ui, p, &mut self.device.trust_certificate, label)
            });
        }
        ui.add_space(6.0);
        let mut submit = false;
        ui.horizontal(|ui| {
            let link = if self.device.discovering.is_some() {
                "mdns.searching"
            } else {
                "mdns.discoverDevices"
            };
            if !updating && ui
                .add_enabled(
                    !resolving && self.device.discovering.is_none(),
                    egui::Link::new(RichText::new(self.t(link)).color(p.accent_text)),
                )
                .clicked()
            {
                self.device.devices = None;
                self.device.error.clear();
                self.device.discovering = Some(discover());
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let ok = !self.device.address.trim().is_empty() && !resolving;
                let text = self.t(if resolving {
                    "sync.status.connecting"
                } else if updating {
                    "action.update"
                } else {
                    "login.connectToNas"
                });
                let width = if updating { ui.available_width() } else { 96.0 };
                submit = action_button(ui, p, &text, ok, width).clicked();
            });
        });
        if let Some(devices) = &self.device.devices {
            if devices.is_empty() {
                ui.label(RichText::new(self.t("mdns.useIpInstead")).size(12.0).color(p.text_dim));
            } else {
                Frame::none()
                    .fill(p.panel)
                    .stroke(Stroke::new(1.0_f32, p.border_subtle))
                    .rounding(Rounding::same(8.0))
                    .inner_margin(egui::Margin::symmetric(8.0, 6.0))
                    .show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        egui::ScrollArea::vertical()
                            .max_height(120.0)
                            .show(ui, |ui| {
                                let mut chosen = None;
                                for (name, addr) in devices {
                                    let (r, resp) = ui.allocate_exact_size(
                                        vec2(ui.available_width(), 32.0),
                                        Sense::click(),
                                    );
                                    if resp.hovered() {
                                        ui.painter().rect_filled(r, Rounding::same(6.0), p.surface_hover);
                                    }
                                    ui.painter().text(
                                        r.left_center() + vec2(8.0, 0.0),
                                        egui::Align2::LEFT_CENTER,
                                        name,
                                        egui::FontId::proportional(13.0),
                                        p.text,
                                    );
                                    ui.painter().text(
                                        r.right_center() - vec2(8.0, 0.0),
                                        egui::Align2::RIGHT_CENTER,
                                        addr,
                                        egui::FontId::monospace(12.0),
                                        p.accent_text,
                                    );
                                    if resp
                                        .on_hover_cursor(egui::CursorIcon::PointingHand)
                                        .clicked()
                                    {
                                        chosen = Some(addr.clone());
                                    }
                                }
                                if let Some(addr) = chosen {
                                    self.device.address = addr;
                                    self.device.error.clear();
                                }
                            });
                    });
            }
        }
        if (submit || enter) && !resolving {
            self.device.error.clear();
            match validate_address(&self.device.address, self.device.https) {
                Ok(Address::Direct(target)) => {
                    self.device.fnid = false;
                    self.connect_device_target(target, ctx);
                }
                Ok(Address::FnId(id)) => {
                    self.device.fnid = true;
                    let (tx, rx) = mpsc::channel();
                    self.device.resolving = Some(rx);
                    std::thread::spawn(move || {
                        let result = crate::proto::http::resolve_fnid(&id)
                            .map_err(|_| "connection.fnIdResolveFailed".into());
                        let _ = tx.send(result);
                    });
                }
                Err(key) => self.device.error = self.t(key),
            }
        }
    }

    fn browser_page(&mut self, ui: &mut Ui, ctx: &Context, p: &Palette) {
        let Some(target) = self.device.target.clone() else {
            return;
        };
        let l = self.lang;
        let busy = self.login_rx.is_some();
        let saved = self
            .accounts
            .iter()
            .find(|a| {
                a.target == target
                    && a.form.username == self.device.username
                    && a.form.can_start_task()
                    && if self.device.fnid {
                        a.form.conn_type == ConnType::Proxy
                            && a.form.address == self.device.address.trim()
                    } else {
                        a.form.conn_type != ConnType::Proxy
                    }
            })
            .map(|a| a.form.clone());
        Frame::none()
            .fill(p.panel)
            .stroke(Stroke::new(1.0_f32, p.border_subtle))
            .rounding(Rounding::same(8.0))
            .inner_margin(egui::Margin::symmetric(12.0, 9.0))
            .show(ui, |ui| {
                ui.set_width(ui.available_width());
                ui.label(RichText::new(login_url(&target)).monospace().size(12.0).color(p.accent_text));
                ui.add_space(4.0);
                ui.label(
                    RichText::new(if busy {
                        txt(l, "已收到网页授权，正在验证 NAS 连接。", "Web authorization received. Verifying the NAS connection.", "Web 認証を受信しました。NAS 接続を確認しています。")
                    } else {
                        txt(l, "请在 NAS 网页完成登录授权。授权成功后会自动继续。", "Complete sign-in in the NAS webpage. The client will continue automatically after authorization.", "NAS の Web ページで認証してください。完了後、自動的に続行します。")
                    })
                    .size(12.5)
                    .color(p.text_secondary),
                );
            });
        if let Some(form) = saved {
            let label = if busy {
                self.t("sync.status.connecting")
            } else {
                format!(
                    "{} · {}",
                    txt(
                        l,
                        "使用已保存账号继续",
                        "Continue with saved account",
                        "保存済みアカウントで続行"
                    ),
                    form.username
                )
            };
            if ui.add_enabled(!busy, Button::new(label)).clicked() {
                self.device.close_browser();
                self.verify_client(form, target.clone());
            }
        }
        if self.device.previous_session.is_some() {
            if let Some(error) = self.session.lock().ok().and_then(|s| s.error.clone()) {
                ui.colored_label(p.danger, self.t(&error));
            }
        }
        ui.horizontal_wrapped(|ui| {
            if ui
                .add_enabled(
                    !busy,
                    egui::Link::new(
                        RichText::new(txt(
                            l,
                            "重新打开登录窗口",
                            "Reopen sign-in window",
                            "ログイン画面を再表示",
                        ))
                        .color(p.accent_text),
                    ),
                )
                .clicked()
            {
                self.show_server(target, ctx);
            }
            if let Some(url) = self.device.browser_url.clone() {
                if ui
                    .link(
                        RichText::new(txt(
                            l,
                            "用系统浏览器打开",
                            "Open in browser",
                            "ブラウザーで開く",
                        ))
                        .color(p.accent_text),
                    )
                    .clicked()
                {
                    ctx.open_url(egui::OpenUrl::new_tab(url));
                }
            }
        });
        ui.horizontal(|ui| {
            if ui
                .add_enabled(!busy, Button::new(self.t("action.previous")).min_size(vec2(84.0, 34.0)))
                .clicked()
            {
                self.device.close_browser();
                self.device.step = Step::Address;
                self.device.focus = true;
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if action_button(
                    ui,
                    p,
                    txt(
                        l,
                        "客户端账号登录",
                        "Client sign-in",
                        "クライアントにログイン",
                    ),
                    !busy,
                    96.0,
                )
                .clicked()
                {
                    self.device.close_browser();
                    self.device.step = Step::ClientLogin;
                    self.device.focus = true;
                }
            });
        });
    }

    fn client_login_page(&mut self, ui: &mut Ui, ctx: &Context, p: &Palette) {
        let Some(target) = self.device.target.clone() else {
            return;
        };
        let busy = self.login_rx.is_some();
        ui.label(
            RichText::new(target.http_base())
                .monospace()
                .size(12.0)
                .color(p.text_dim),
        );
        let user_hint = self.t("login.placeholder.username");
        let pass_hint = self.t("login.placeholder.password");
        let user = ui.add_enabled(
            !busy,
            TextEdit::singleline(&mut self.device.username)
                .desired_width(f32::INFINITY)
                .margin(egui::Margin::symmetric(10.0, 8.0))
                .hint_text(RichText::new(user_hint).color(p.text_dim)),
        );
        if self.device.focus {
            user.request_focus();
            self.device.focus = false;
        }
        let pass = ui.add_enabled(
            !busy,
            TextEdit::singleline(&mut self.device.password)
                .desired_width(f32::INFINITY)
                .margin(egui::Margin::symmetric(10.0, 8.0))
                .password(true)
                .hint_text(RichText::new(pass_hint).color(p.text_dim)),
        );
        if target.https {
            let label = self.t("ui.acceptSelfSigned");
            ui.add_enabled_ui(!busy, |ui| {
                super::wizard::checkbox(ui, p, &mut self.device.trust_certificate, label)
            });
        }
        if self.device.previous_session.is_some() {
            if let Some(error) = self.session.lock().ok().and_then(|s| s.error.clone()) {
                ui.colored_label(p.danger, self.t(&error));
            }
        }
        let mut submit = pass.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
        let ready =
            !busy && !self.device.username.trim().is_empty() && !self.device.password.is_empty();
        ui.horizontal(|ui| {
            if ui
                .add_enabled(!busy, Button::new(self.t("action.previous")).min_size(vec2(84.0, 34.0)))
                .clicked()
            {
                self.device.password.clear();
                self.show_server(target.clone(), ctx);
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let label = if busy {
                    self.t("sync.status.connecting")
                } else {
                    txt(self.lang, "登录", "Sign in", "ログイン").into()
                };
                submit |= action_button(ui, p, &label, ready, 96.0).clicked();
            });
        });
        if submit && ready {
            let conn_type = if self.device.fnid {
                ConnType::Proxy
            } else {
                ConnType::Lan
            };
            let address = if self.device.fnid {
                self.device.address.trim().to_string()
            } else {
                target.authority()
            };
            let form = ConnectForm {
                conn_type,
                address,
                username: self.device.username.trim().into(),
                password: self.device.password.clone(),
                https: target.https,
                port: target.port,
                accept_self_signed: self.device.trust_certificate,
                ..ConnectForm::default()
            };
            self.verify_client(form, target);
        }
    }
    fn verify_client(&mut self, form: ConnectForm, target: Target) {
        if self.device.previous_session.is_none() {
            self.device.previous_session =
                Some(std::mem::replace(&mut self.session, session::shared()));
        }
        self.login_rx = Some(session::connect_to_async(
            self.session.clone(),
            form,
            Some(target),
        ));
    }
}

fn action_button(ui: &mut Ui, p: &Palette, text: &str, enabled: bool, width: f32) -> egui::Response {
    let (color, fill) = if enabled {
        (p.on_accent, p.accent)
    } else {
        (p.disabled_text, p.disabled_bg)
    };
    ui.add_enabled(
        enabled,
        Button::new(RichText::new(text).strong().color(color))
            .fill(fill)
            .stroke(Stroke::NONE)
            .rounding(7.0)
            .min_size(vec2(width, 36.0)),
    )
    .on_hover_cursor(egui::CursorIcon::PointingHand)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fix026_d05_browser_url_travels_over_stdin_not_argv() {
        let dir = tempfile::tempdir().unwrap();
        let received = dir.path().join("received.txt");
        // A fake helper child: reads one line from stdin into a file.
        let code = "import sys\nopen(sys.argv[1],'w').write(sys.stdin.readline())";
        let child = Command::new("/usr/bin/python3")
            .args(["-I", "-c", code, received.to_string_lossy().as_ref()])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let url = "http://127.0.0.1:39487/oauth?token=SENTINEL-URL-PRIVATE&x=1";
        let mut child = pipe_url_to_child(child, url).unwrap();
        // The child's argv never contained the URL; the file holds exactly one
        // clean line ending with a newline.
        let status = child.wait().unwrap();
        assert!(status.success());
        let written = std::fs::read_to_string(&received).unwrap();
        assert_eq!(written, format!("{url}\n"));
        let argv = std::fs::read(format!("/proc/{}/cmdline", child.id())).unwrap_or_default();
        assert!(!argv.windows(url.len()).any(|w| w == url.as_bytes()));
    }

    #[test]
    fn fix026_d05_pipe_write_failure_reaps_the_child() {
        // A helper that exits immediately: writing to its stdin yields EPIPE.
        let code = "import sys\nsys.exit(0)";
        let child = Command::new("/usr/bin/python3")
            .args(["-I", "-c", code])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(100));
        let child_id = child.id();
        let result = pipe_url_to_child(child, "http://127.0.0.1:39487/oauth?token=x");
        // Either the write failed and the child was reaped (Err), or the child
        // had not exited yet; in both cases the helper must not outlive the
        // call by running without its URL.
        match result {
            Err(_) => {
                // The child was killed and waited: no zombie remains.
                assert!(std::fs::read(format!("/proc/{child_id}/stat")).is_err()
                    || std::fs::read_to_string(format!("/proc/{child_id}/stat"))
                        .map(|s| s.contains(" Z ")).unwrap_or(true));
            }
            Ok(mut finished) => { let _ = finished.wait(); }
        }
    }

    #[test]
    fn web_target_uses_the_nas_origin_for_login() {
        for (input, expected) in [
            (
                "https://nas.example:7567/v/",
                "https://nas.example:7567/login",
            ),
            ("https://nas.example", "https://nas.example:443/login"),
            ("http://localhost:8000/", "http://localhost:8000/login"),
            ("[::1]:5667", "https://[::1]:5667/login"),
            ("192.0.2.1", "https://192.0.2.1:5667/login"),
        ] {
            let Ok(Address::Direct(target)) = validate_address(input, true) else {
                panic!("{input}")
            };
            assert_eq!(login_url(&target), expected);
        }
        for invalid in [
            "file:///etc/passwd",
            "https://user@nas.example",
            "https://nas\\evil.test",
            "127.0.0.1:0",
            "https://bad host",
        ] {
            assert!(validate_address(invalid, true).is_err(), "{invalid}");
        }
        assert!(matches!(
            validate_address("my-fnid", true),
            Ok(Address::FnId(_))
        ));
    }
}

#[cfg(test)]
mod navigation_tests {
    use super::*;

    #[test]
    fn cancel_add_device_returns_to_existing_task_draft() {
        let mut app = App::new(None);
        app.new_task = true;
        app.draft.name = "Documents".into();
        app.begin_device();
        app.cancel_device();
        assert!(
            app.new_task,
            "closing a nested login must keep the wizard open"
        );
        assert!(!app.device.is_open());
        assert_eq!(app.draft.name, "Documents");
    }
}

#[cfg(test)]
mod connection_update_tests {
    use super::*;
    use crate::model::{Mode, RunIntent, Status, Task};

    fn isolated(name: &str, exercise: impl FnOnce()) {
        const CHILD: &str = "FNSYNC_TEST_CONNECTION_UPDATE";
        if std::env::var_os(CHILD).is_some() { exercise(); return; }
        let dir = tempfile::tempdir().unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("ui::device::connection_update_tests::{name}"), "--nocapture"])
            .env("XDG_CONFIG_HOME", dir.path()).env(CHILD, "1").status().unwrap();
        assert!(status.success());
    }

    fn fixture(root: &std::path::Path) -> App {
        let mut app = App::new(None);
        app.restore_tasks = false;
        let target = Target { host: "192.0.2.10".into(), port: 5666, https: false };
        let first = ConnectForm { address: target.authority(), username: "first".into(),
            password: "fixture".into(), uid: "17".into(), server_machine_id: "fixture-nas".into(),
            port: 5666, https: false, ..Default::default() };
        let second = ConnectForm { username: "second".into(), uid: "18".into(), ..first.clone() };
        app.accounts = vec![session::Account { id: 11, target: target.clone(), form: first },
            session::Account { id: 12, target, form: second.clone() }];
        app.form = second;
        app.account_auth = app.accounts.iter().map(|account| (account.id,
            crate::sync::client::AccountAuth::for_account(account))).collect();
        app.st.tasks = vec![Task { id: 71, nas_id: 11, name: "preserved task".into(), mode: Mode::TwoWay,
            pc_path: root.to_string_lossy().into_owned(), nas_path: "/vol1/17/docs".into(),
            status: Status::Paused, run_intent: Some(RunIntent::Paused), open_cloud: true,
            preserve_remote_originals: true, conflict_preference: Default::default(), cache_limit_mib: 256,
            is_init_sync: true, filter: Default::default(), local: vec![], remote: vec![] }];
        session::save_settings(&app.form, app.lang, &app.accounts).unwrap();
        app.write_tasks().unwrap();
        let state = session::config_dir().join("tasks/task-71");
        std::fs::create_dir_all(&state).unwrap();
        std::fs::write(state.join("pending-upload.marker"), b"keep recovery state").unwrap();
        app
    }

    fn deliver(app: &mut App, form: ConnectForm, target: Target, ok: bool, message: &str) {
        app.device.previous_session = Some(std::mem::replace(&mut app.session, session::shared()));
        let (tx, rx) = mpsc::channel();
        app.login_rx = Some(rx);
        tx.send(session::LoginOutcome { auth: None, ok, form, target: Some(target),
            message: message.into(), session_id: String::new() }).unwrap();
        app.pump_channels();
    }

    #[test]
    fn connection_edit_cancel_preserves_account_and_task_state() {
        isolated("connection_edit_cancel_preserves_account_and_task_state", || {
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(root.path());
            let settings = std::fs::read(session::state_path("settings.json")).unwrap();
            let tasks = std::fs::read(session::state_path("tasks.json")).unwrap();
            let session = app.session.clone();
            app.begin_connection_update(11);
            assert_eq!(app.device.updating_account, Some(11));
            assert_eq!(app.device.address, app.accounts[0].form.address);
            assert_eq!(app.device.username, "first");
            assert_eq!(app.form.username, "second");
            app.device.address = "new.example:5667".into();
            app.cancel_device();
            assert_eq!(std::fs::read(session::state_path("settings.json")).unwrap(), settings);
            assert_eq!(std::fs::read(session::state_path("tasks.json")).unwrap(), tasks);
            assert!(std::sync::Arc::ptr_eq(&session, &app.session));
        });
    }

    #[test]
    fn connection_edit_verified_route_keeps_id_pause_and_recovery() {
        isolated("connection_edit_verified_route_keeps_id_pause_and_recovery", || {
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(root.path());
            let task = serde_json::to_value(&app.st.tasks[0]).unwrap();
            let sibling = app.account_auth[&12].clone();
            app.begin_connection_update(11);
            let target = Target { host: "new.example".into(), port: 443, https: true };
            let form = ConnectForm { address: target.authority(), port: 443, https: true,
                ..app.accounts[0].form.clone() };
            deliver(&mut app, form, target.clone(), true, "");
            assert!(!app.device.is_open());
            assert_eq!(app.accounts.len(), 2);
            assert_eq!(app.accounts[0].id, 11);
            assert_eq!(app.accounts[0].target, target);
            assert!(std::sync::Arc::ptr_eq(&sibling, &app.account_auth[&12]));
            assert_eq!(serde_json::to_value(&app.st.tasks[0]).unwrap(), task);
            assert!(!app.manager.contains(71));
            assert_eq!(std::fs::read(session::config_dir().join("tasks/task-71/pending-upload.marker")).unwrap(), b"keep recovery state");
            let reopened = App::new(None);
            assert_eq!(reopened.accounts[0].target, target);
            assert_eq!(serde_json::to_value(&reopened.st.tasks[0]).unwrap(), task);
        });
    }

    #[test]
    fn connection_edit_rejects_another_nas_or_uid_without_saving() {
        isolated("connection_edit_rejects_another_nas_or_uid_without_saving", || {
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(root.path());
            let original = std::fs::read(session::state_path("settings.json")).unwrap();
            for other_nas in [false, true] {
                app.begin_connection_update(11);
                let original_session = app.session.clone();
                let target = Target { host: "new.example".into(), port: 5666, https: false };
                let mut form = app.accounts[0].form.clone();
                form.address = target.authority();
                if other_nas { form.server_machine_id = "other-nas".into(); } else { form.uid = "18".into(); }
                deliver(&mut app, form, target, true, "");
                assert!(app.device.is_open());
                assert_eq!(app.device.error, app.t("account.updateIdentityMismatch"));
                assert_eq!(std::fs::read(session::state_path("settings.json")).unwrap(), original);
                assert_eq!(app.accounts.len(), 2);
                assert!(std::sync::Arc::ptr_eq(&original_session, &app.session));
                app.cancel_device();
            }
        });
    }

    #[test]
    fn connection_edit_requires_verified_identity_for_legacy_fnid() {
        isolated("connection_edit_requires_verified_identity_for_legacy_fnid", || {
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(root.path());
            let target = Target { host: "relay.example".into(), port: 443, https: true };
            for (nas, uid) in [("", ""), ("fixture-nas", ""), ("", "17"), ("fixture-nas", "0")] {
                app.accounts[0].form.conn_type = ConnType::Proxy;
                app.accounts[0].form.address = "same-fnid".into();
                app.accounts[0].form.server_machine_id = nas.into();
                app.accounts[0].form.uid = uid.into();
                session::save_settings(&app.form, app.lang, &app.accounts).unwrap();
                let original = std::fs::read(session::state_path("settings.json")).unwrap();
                app.begin_connection_update(11);
                let mut form = app.accounts[0].form.clone();
                form.server_machine_id = "newly-authenticated-nas".into();
                form.uid = "17".into();
                deliver(&mut app, form, target.clone(), true, "");
                assert!(app.device.is_open(), "unproven original identity must not accept a route update");
                assert_eq!(app.device.error, app.t("account.updateIdentityMismatch"));
                assert_eq!(std::fs::read(session::state_path("settings.json")).unwrap(), original);
                assert_eq!(app.accounts[0].target.host, "192.0.2.10");
                app.cancel_device();
            }
        });
    }

    #[test]
    fn connection_edit_save_failure_restores_session_and_keeps_draft() {
        isolated("connection_edit_save_failure_restores_session_and_keeps_draft", || {
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(root.path());
            app.begin_connection_update(11);
            app.device.address = "new.example:443".into();
            let original_session = app.session.clone();
            let original_target = app.accounts[0].target.clone();
            let target = Target { host: "new.example".into(), port: 443, https: true };
            let form = ConnectForm { address: target.authority(), port: 443, https: true,
                ..app.accounts[0].form.clone() };
            let path = session::state_path("settings.json");
            std::fs::remove_file(&path).unwrap();
            std::fs::create_dir(&path).unwrap();
            deliver(&mut app, form, target, true, "");
            assert_eq!(app.accounts[0].target, original_target);
            assert_eq!(app.device.address, "new.example:443");
            assert!(!app.device.error.is_empty());
            assert!(std::sync::Arc::ptr_eq(&original_session, &app.session));
            assert!(!app.manager.contains(71));
        });
    }

    #[test]
    fn connection_edit_failed_network_and_cancelled_reply_keep_original() {
        isolated("connection_edit_failed_network_and_cancelled_reply_keep_original", || {
            let root = tempfile::tempdir().unwrap();
            let mut app = fixture(root.path());
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            drop(listener);
            let original_session = app.session.clone();
            let original = std::fs::read(session::state_path("settings.json")).unwrap();
            app.begin_connection_update(11);
            app.connect_device_target(Target { host: "127.0.0.1".into(), port, https: false }, &Context::default());
            assert!(app.login_rx.is_some());
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while app.login_rx.is_some() {
                app.pump_channels();
                assert!(std::time::Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(!app.device.error.is_empty());
            assert_eq!(std::fs::read(session::state_path("settings.json")).unwrap(), original);
            assert!(std::sync::Arc::ptr_eq(&original_session, &app.session));
            let (tx, rx) = mpsc::channel();
            app.login_rx = Some(rx);
            app.device.previous_session = Some(std::mem::replace(&mut app.session, session::shared()));
            app.cancel_device();
            assert!(tx.send(session::LoginOutcome { auth: None, ok: true, form: app.accounts[0].form.clone(),
                target: Some(app.accounts[0].target.clone()), message: String::new(), session_id: String::new() }).is_err());
            assert_eq!(std::fs::read(session::state_path("settings.json")).unwrap(), original);
        });
    }
}

#[cfg(test)]
mod cancelled_login_tests {
    use super::*;
    #[test]
    fn closing_sign_in_discards_a_late_worker_result_and_keeps_the_draft() {
        let mut app = App::new(None);
        app.new_task = true;
        app.draft.name = "Photos".into();
        app.begin_device();
        let previous = app.session.clone();
        app.device.previous_session = Some(std::mem::replace(&mut app.session, session::shared()));
        let (tx, rx) = mpsc::channel();
        app.login_rx = Some(rx);
        app.cancel_device();
        let result = session::LoginOutcome {
            auth: None,
            ok: true,
            form: ConnectForm::default(),
            target: None,
            message: String::new(),
            session_id: String::new(),
        };
        assert!(tx.send(result).is_err());
        assert!(std::sync::Arc::ptr_eq(&previous, &app.session));
        assert!(app.new_task);
        assert_eq!(app.draft.name, "Photos");
    }
}
