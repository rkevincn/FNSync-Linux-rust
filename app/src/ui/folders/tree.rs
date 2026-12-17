use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(in crate::ui) struct FolderTree {
    children: BTreeMap<String, Vec<String>>,
    expanded: BTreeSet<String>,
    loading: BTreeMap<String, Receiver<Listing>>,
    errors: BTreeMap<String, String>,
    reveal: Option<String>,
    focus: Option<String>,
}

fn within(path: &str, root: &str) -> bool {
    Path::new(path).starts_with(root)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mark {
    All,
    Some,
    None,
}

fn mark(path: &str, excluded: &[String]) -> Mark {
    if excluded.iter().any(|p| within(path, p)) {
        Mark::None
    } else if excluded.iter().any(|p| within(p, path)) {
        Mark::Some
    } else {
        Mark::All
    }
}

fn toggle(path: &str, excluded: &mut Vec<String>) {
    let include = mark(path, excluded) != Mark::All;
    excluded.retain(|p| !within(p, path));
    if !include {
        excluded.push(path.to_owned());
    }
}

impl FolderTree {
    pub(super) fn reveal(&mut self, path: &str) {
        if !path.is_empty() {
            self.reveal = Some(path.to_owned());
        }
    }

    fn expand(&mut self, app: &App, local: bool, path: &str) {
        self.expanded.insert(path.to_owned());
        if !self.children.contains_key(path) && !self.loading.contains_key(path) {
            self.errors.remove(path);
            self.loading
                .insert(path.into(), app.folder_listing(local, path.into()));
        }
    }

    pub(super) fn set_children(&mut self, path: &str, children: Vec<String>) {
        self.loading.remove(path);
        self.errors.remove(path);
        self.children.insert(path.into(), children);
    }

    pub(super) fn poll(&mut self, ctx: &Context) {
        self.loading.retain(|path, rx| {
            match rx.try_recv() {
                Ok(Ok(listing)) => {
                    self.children.insert(path.clone(), listing.folders);
                }
                Ok(Err(err)) => {
                    self.errors.insert(path.clone(), err);
                }
                Err(TryRecvError::Empty) => return true,
                Err(TryRecvError::Disconnected) => {
                    self.errors
                        .insert(path.clone(), "connection.handshakeFailed".into());
                }
            }
            false
        });
        if !self.loading.is_empty() {
            ctx.request_repaint_after(std::time::Duration::from_millis(50));
        }
    }

    pub(in crate::ui) fn filters(
        &mut self,
        ui: &mut Ui,
        app: &App,
        local: bool,
        root: &str,
        excluded: &mut Vec<String>,
        mode: &str,
    ) {
        self.poll(ui.ctx());
        if !self.errors.contains_key(root) {
            self.expand(app, local, root);
        }
        let roots = self.children.get(root).cloned().unwrap_or_default();
        self.status(ui, app, local, root);
        if roots.is_empty() {
            return;
        }
        let relative = |p: &str| {
            Path::new(p)
                .strip_prefix(root)
                .ok()?
                .to_str()
                .map(String::from)
        };
        let direct: Vec<_> = roots.iter().filter_map(|p| relative(p)).collect();
        let mut all = direct.iter().all(|p| mark(p, excluded) == Mark::All);
        let partial = !all && direct.iter().any(|p| mark(p, excluded) != Mark::None);
        if ui
            .add(egui::Checkbox::new(&mut all, format!("{} · {}", mode, app.t("folder.selectAll"))).indeterminate(partial))
            .changed()
        {
            excluded.retain(|p| !direct.iter().any(|d| within(p, d)));
            if !all {
                excluded.extend(direct);
            }
        }
        let width = self.children.values().flatten().map(|path| {
            let relative = Path::new(path).strip_prefix(root).unwrap_or(Path::new(path));
            let label = relative.file_name().map(|name| name.to_string_lossy().chars().count()).unwrap_or(0);
            label as f32 * 14. + relative.components().count() as f32 * 17. + 90.
        }).fold(ui.available_width(), f32::max);
        egui::ScrollArea::horizontal().id_salt("selection-paths").auto_shrink([false, true]).show(ui, |ui| {
            ui.set_min_width(width);
            self.rows(ui, app, local, &roots, "", Some((root, excluded)));
        });
    }

    fn status(&mut self, ui: &mut Ui, app: &App, local: bool, path: &str) {
        if let Some(err) = self.errors.get(path) {
            let msg = folder_message(app, err);
            ui.horizontal_wrapped(|ui| {
                ui.colored_label(app.palette(ui.ctx()).danger, msg);
                if ui.button(app.t("task.retry")).clicked() {
                    self.expand(app, local, path);
                }
            });
        } else if self.loading.contains_key(path) {
            ui.spinner();
        } else if self.children.get(path).is_some_and(Vec::is_empty) {
            ui.weak(app.t("wizard.noFolders"));
        }
    }

    pub(super) fn rows(
        &mut self,
        ui: &mut Ui,
        app: &App,
        local: bool,
        roots: &[String],
        selected: &str,
        mut filter: Option<(&str, &mut Vec<String>)>,
    ) -> Option<String> {
        let p = app.palette(ui.ctx());
        let mut next = None;
        ui.spacing_mut().item_spacing.y = 1.;
        let mut stack: Vec<_> = roots.iter().rev().map(|s| (s.clone(), 0usize)).collect();
        let mut visible = Vec::new();
        let mut move_focus = None;
        while let Some((path, level)) = stack.pop() {
            let relative = if let Some((root, _)) = &filter {
                let Some(rel) = Path::new(&path)
                    .strip_prefix(root)
                    .ok()
                    .and_then(Path::to_str)
                else {
                    continue;
                };
                if !crate::sync::remote::valid_relative(rel) {
                    continue;
                }
                rel
            } else {
                ""
            };
            if self
                .reveal
                .as_ref()
                .is_some_and(|to| to != &path && within(to, &path))
                && !self.errors.contains_key(&path)
            {
                self.expand(app, local, &path);
            }
            let open = self.expanded.contains(&path);
            let chosen = selected == path;
            let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 32.), Sense::hover());
            let id = ui.make_persistent_id(("directory", &path));
            // Keep off-screen siblings in the keyboard order without laying out their labels.
            if !open && !ui.is_rect_visible(rect)
                && self.reveal.as_deref() != Some(&path)
                && self.focus.as_deref() != Some(&path)
                && !ui.memory(|m| m.has_focus(id))
            {
                visible.push(path);
                continue;
            }
            let left = rect.left() + (level as f32 * 17.).min(rect.width() * 0.42);
            let arrow = Rect::from_min_size(pos2(left, rect.top()), vec2(24., rect.height()));
            let body = Rect::from_min_max(arrow.right_top(), rect.max);
            let arrow_resp = ui
                .interact(arrow, id.with("open"), Sense::click())
                .on_hover_cursor(egui::CursorIcon::PointingHand);
            let response = ui
                .interact(body, id, Sense::click())
                .on_hover_cursor(egui::CursorIcon::PointingHand);
            if self.focus.as_deref() == Some(&path) {
                response.request_focus();
                response.scroll_to_me(None);
                self.focus = None;
            }
            if self.reveal.as_deref() == Some(&path) {
                response.scroll_to_me_animation(Some(Align::Center), egui::style::ScrollAnimation::none());
                self.reveal = None;
            }
            let keyboard = response.has_focus();
            let key = |key| keyboard && ui.input(|i| i.key_pressed(key));
            let left_key = key(egui::Key::ArrowLeft);
            let right_key = key(egui::Key::ArrowRight);
            if key(egui::Key::ArrowUp) {
                move_focus = visible.len().checked_sub(1);
            }
            if key(egui::Key::ArrowDown) || (right_key && open) {
                move_focus = Some(visible.len() + 1);
            }
            if left_key && !open && level > 0 {
                self.focus = Path::new(&path)
                    .parent()
                    .and_then(Path::to_str)
                    .map(String::from);
            }
            visible.push(path.clone());
            let label = if !local && level == 0 && filter.is_none() {
                nas_folder_label(app.lang, &path)
            } else {
                path.rsplit('/').next().unwrap_or(&path).to_string()
            };
            response
                .widget_info(|| egui::WidgetInfo::labeled(egui::WidgetType::Button, true, &label));
            if chosen || response.hovered() || arrow_resp.hovered() || keyboard {
                ui.painter().rect_filled(
                    rect,
                    5.,
                    if chosen {
                        p.accent_soft
                    } else {
                        p.surface_hover
                    },
                );
            }
            let color = if chosen { p.accent_text } else { p.text };
            let c = arrow.center();
            let points = if open {
                [(-4., -2.), (0., 2.), (4., -2.)]
            } else {
                [(-2., -4.), (2., 0.), (-2., 4.)]
            };
            ui.painter().add(egui::Shape::line(
                points.map(|(x, y)| c + vec2(x, y)).to_vec(),
                Stroke::new(1.45_f32, p.text_secondary),
            ));
            let mut offset = 12.;
            if let Some((_, excluded)) = filter.as_mut() {
                let state = mark(relative, excluded);
                let parent_excluded = excluded.iter().any(|path| relative != path && within(relative, path));
                let box_rect =
                    Rect::from_center_size(body.left_center() + vec2(10., 0.), vec2(15., 15.));
                ui.painter().rect(
                    box_rect,
                    3.,
                    if state == Mark::None {
                        p.input_bg
                    } else {
                        p.accent
                    },
                    Stroke::new(
                        1.0_f32,
                        if state == Mark::None {
                            p.border
                        } else {
                            p.accent
                        },
                    ),
                );
                if state == Mark::Some {
                    ui.painter().line_segment(
                        [
                            box_rect.center() - vec2(4., 0.),
                            box_rect.center() + vec2(4., 0.),
                        ],
                        Stroke::new(1.6_f32, p.on_accent),
                    );
                } else if state == Mark::All {
                    tick(ui, box_rect.center(), p.on_accent);
                }
                if response.clicked() && !parent_excluded {
                    toggle(relative, excluded);
                }
                if parent_excluded { response.clone().on_hover_text(app.t("folder.parentExcluded")); }
                offset += 22.;
            } else if response.clicked() {
                next = Some(path.clone());
            }
            let icon = body.left_center() + vec2(offset, 0.);
            paint_folder_glyph(
                ui.painter(),
                icon,
                if chosen {
                    p.accent_text
                } else {
                    p.text_secondary
                },
            );
            let text = egui::WidgetText::from(RichText::new(label).size(13.5)).into_galley(
                ui,
                Some(egui::TextWrapMode::Truncate),
                (body.width() - offset - 40.).max(1.),
                egui::TextStyle::Button,
            );
            ui.painter()
                .galley(icon + vec2(15., -text.size().y / 2.), text, color);
            if chosen {
                tick(ui, body.right_center() - vec2(14., 0.), p.accent_text);
            }
            let double = filter.is_none() && response.double_clicked();
            response.on_hover_text(if local {
                path.clone()
            } else {
                nas_folder_label(app.lang, &path)
            });
            if arrow_resp.clicked() || double || left_key && open || right_key && !open {
                self.reveal = None;
                if open && !double {
                    self.expanded.remove(&path);
                } else {
                    self.expand(app, local, &path);
                }
                ui.ctx().request_repaint();
            }
            if self.expanded.contains(&path) {
                self.status(ui, app, local, &path);
                if let Some(items) = self.children.get(&path) {
                    stack.extend(items.iter().rev().map(|s| (s.clone(), level + 1)));
                }
            }
        }
        if let Some(i) = move_focus {
            self.focus = visible.get(i).cloned();
            ui.ctx().request_repaint();
        }
        next
    }
}

fn tick(ui: &Ui, c: egui::Pos2, color: egui::Color32) {
    ui.painter().add(egui::Shape::line(
        vec![c + vec2(-4., 0.), c + vec2(-1., 3.), c + vec2(5., -3.)],
        Stroke::new(1.65_f32, color),
    ));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subtree_marks_keep_unrelated_and_unloaded_exclusions() {
        let mut rules = vec![
            "Photos/raw".into(),
            "Photos-old/keep".into(),
            "unopened/sub".into(),
        ];
        assert_eq!(mark("Photos", &rules), Mark::Some);
        assert_eq!(mark("Photos/raw/drafts", &rules), Mark::None);
        assert_eq!(mark("Photos/albums", &rules), Mark::All);
        toggle("Photos", &mut rules);
        assert_eq!(mark("Photos", &rules), Mark::All);
        toggle("Photos", &mut rules);
        assert_eq!(mark("Photos", &rules), Mark::None);
        assert_eq!(rules, ["Photos-old/keep", "unopened/sub", "Photos"]);
    }
}
