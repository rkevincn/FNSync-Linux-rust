//! Font loading.
//!
//! egui ships a Latin-only face, so a Chinese UI renders as tofu unless a CJK
//! font is installed. This module finds one on the system and registers it as
//! the fallback for proportional and monospace text.
//!
//! `.ttc` collections are supported: the font crates in egui read the first
//! face out of a collection, and every Noto CJK collection starts with the
//! Simplified Chinese face for `NotoSansCJK-*.ttc`.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use egui::{FontData, FontDefinitions, FontFamily};

/// Candidate paths, best first. Naming a concrete file per distro family keeps
/// this predictable; a directory scan is the last resort.
const CANDIDATES: &[&str] = &[
    // Debian/Ubuntu
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Medium.ttc",
    "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
    "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
    "/usr/share/fonts/truetype/arphic/uming.ttc",
    // Fedora
    "/usr/share/fonts/google-noto-cjk/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/google-noto-sans-cjk-fonts/NotoSansCJK-Regular.ttc",
    // Arch
    "/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/adobe-source-han-sans/SourceHanSansCN-Regular.otf",
    // openSUSE
    "/usr/share/fonts/truetype/NotoSansCJK-Regular.ttc",
];

/// Single-face formats that egui reads natively.
const CANDIDATES_SINGLE: &[&str] = &[
    "/usr/share/fonts/opentype/noto/NotoSansCJKsc-Regular.otf",
    "/usr/share/fonts/opentype/source-han-sans/SourceHanSansCN-Regular.otf",
    "/usr/share/fonts/truetype/noto/NotoSansSC-Regular.ttf",
    "/usr/share/fonts/truetype/droid/DroidSansFallbackFull.ttf",
];

fn exists(p: &str) -> Option<PathBuf> {
    let path = Path::new(p);
    if path.is_file() {
        Some(path.to_path_buf())
    } else {
        None
    }
}

/// Walk the usual font roots for anything whose name suggests CJK coverage.
fn scan_font_dirs() -> Option<PathBuf> {
    const ROOTS: &[&str] = &[
        "/usr/share/fonts",
        "/usr/local/share/fonts",
        "/usr/share/fonts/truetype",
    ];
    let mut stack: Vec<PathBuf> = ROOTS.iter().map(PathBuf::from).collect();
    let mut best: Option<(u8, PathBuf)> = None;
    let mut visited = 0;

    while let Some(dir) = stack.pop() {
        visited += 1;
        if visited > 400 {
            break;
        }
        let Ok(rd) = std::fs::read_dir(&dir) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            let Some(name) = p.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let lower = name.to_ascii_lowercase();
            let rank = if lower.contains("notosanscjk") || lower.contains("sourcehansans") {
                0
            } else if lower.contains("wqy") || lower.contains("microhei") || lower.contains("zenhei")
            {
                1
            } else if lower.contains("droidsansfallback") {
                2
            } else if lower.contains("cjk") || lower.contains("uming") || lower.contains("ukai") {
                3
            } else {
                continue;
            };
            let usable = lower.ends_with(".ttf")
                || lower.ends_with(".otf")
                || lower.ends_with(".ttc")
                || lower.ends_with(".otc");
            if !usable {
                continue;
            }
            if best.as_ref().map(|(r, _)| rank < *r).unwrap_or(true) {
                best = Some((rank, p));
            }
        }
    }
    best.map(|(_, p)| p)
}

/// Which font file was chosen, once resolved.
pub fn found_font() -> Option<&'static Path> {
    static FOUND: OnceLock<Option<PathBuf>> = OnceLock::new();
    FOUND
        .get_or_init(|| {
            CANDIDATES
                .iter()
                .chain(CANDIDATES_SINGLE.iter())
                .find_map(|p| exists(p))
                .or_else(scan_font_dirs)
        })
        .as_deref()
}

/// Install the CJK fallback. Returns the path used, if any.
///
/// Without a font the UI still runs; Chinese then shows as boxes, and the
/// caller surfaces a warning instead of silently pretending it worked.
pub fn install(ctx: &egui::Context) -> Option<PathBuf> {
    let (path, fonts) = load()?;
    ctx.set_fonts(fonts);
    Some(path)
}

pub fn load() -> Option<(PathBuf, FontDefinitions)> {
    if disabled_by_env() {
        return None;
    }
    let path = found_font()?.to_path_buf();
    // Borrow one copy for every window. Owned FontData is cloned again by
    // egui when it constructs each scaled font atlas.
    static CJK_BYTES: OnceLock<Option<Vec<u8>>> = OnceLock::new();
    let bytes = CJK_BYTES.get_or_init(|| std::fs::read(&path).ok()).as_deref()?;

    let mut fonts = FontDefinitions::default();
    let name = "cjk".to_string();
    fonts
        .font_data
        .insert(name.clone(), FontData::from_static(bytes));

    // Append, so Latin glyphs keep egui's own metrics and CJK fills the gaps.
    for family in [FontFamily::Proportional, FontFamily::Monospace] {
        fonts
            .families
            .entry(family)
            .or_default()
            .push(name.clone());
    }

    Some((path, fonts))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_font_is_found_on_this_host() {
        // The build host has Noto CJK; if it ever disappears this test tells us
        // before a user sees tofu.
        let f = found_font();
        assert!(f.is_some(), "no CJK font found; the UI would render boxes");
        let p = f.unwrap();
        assert!(p.is_file(), "{}", p.display());
        let name = p.file_name().unwrap().to_string_lossy().to_ascii_lowercase();
        assert!(
            name.contains("cjk") || name.contains("wqy") || name.contains("fallback"),
            "unexpected font {}",
            name
        );
    }
}

/// Test hook: when `FNSYNC_NO_CJK=1` the CJK fallback is skipped, which lets
/// the self-check prove the font actually changes what is drawn.
pub fn disabled_by_env() -> bool {
    std::env::var("FNSYNC_NO_CJK").map(|v| v == "1").unwrap_or(false)
}
