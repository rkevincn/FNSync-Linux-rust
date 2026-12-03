//! Localisation, backed by the exact string tables shipped inside the macOS
//! app.
//!
//! The binary carries three complete JSON bundles (`en`, `ja`, `zh-CN`) with
//! 447 keys each and identical key sets. They are embedded here at compile
//! time, so the Linux build speaks the same words as the original rather than
//! a hand-written approximation.
//!
//! `__BRAND_SYNC__` / `__BRAND_ID__` / `__BRAND_CONNECT__` placeholders are
//! substituted the way the front end does.

use std::collections::HashMap;
use std::sync::OnceLock;

pub const EN: &str = include_str!("../locales/en.json");
pub const JA: &str = include_str!("../locales/ja.json");
pub const ZH: &str = include_str!("../locales/zh-CN.json");

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Lang {
    ZhCn,
    En,
    Ja,
}

impl Lang {
    pub fn code(self) -> &'static str {
        match self {
            Lang::ZhCn => "zh-CN",
            Lang::En => "en",
            Lang::Ja => "ja",
        }
    }

    /// The label the original shows in its language picker.
    pub fn native_name(self) -> &'static str {
        match self {
            Lang::ZhCn => "简体中文",
            Lang::En => "English",
            Lang::Ja => "日本語",
        }
    }

    pub fn all() -> [Lang; 3] {
        [Lang::ZhCn, Lang::En, Lang::Ja]
    }

    pub fn from_code(code: &str) -> Option<Lang> {
        match code {
            "zh-CN" | "zh_CN" | "zh" => Some(Lang::ZhCn),
            "en" | "en-US" | "en_US" => Some(Lang::En),
            "ja" | "ja-JP" => Some(Lang::Ja),
            _ => None,
        }
    }

    fn raw(self) -> &'static str {
        match self {
            Lang::ZhCn => ZH,
            Lang::En => EN,
            Lang::Ja => JA,
        }
    }
}

fn table(lang: Lang) -> &'static HashMap<String, String> {
    static TABLES: OnceLock<[HashMap<String, String>; 3]> = OnceLock::new();
    let tables = TABLES.get_or_init(|| {
        let parse = |s: &str| -> HashMap<String, String> {
            serde_json::from_str(s).unwrap_or_default()
        };
        [parse(ZH), parse(EN), parse(JA)]
    });
    match lang {
        Lang::ZhCn => &tables[0],
        Lang::En => &tables[1],
        Lang::Ja => &tables[2],
    }
}

/// Brand substitutions the original front end performs.
fn brand(s: &str) -> String {
    s.replace("__BRAND_SYNC__", "飞牛同步")
        .replace("__BRAND_ID__", "FnConnect")
        .replace("__BRAND_CONNECT__", "FnConnect")
        .replace("__BRAND_NAS__", "fnOS")
        .replace("__BRAND__", "飞牛")
}

/// Look a key up, falling back to English and then to the key itself.
///
/// The original's workflow when a key is missing is visible in its own
/// fallback path (`Asset ... not found; fallback to /index.html`), so returning
/// the key is the honest thing to show rather than an empty label.
pub fn t(lang: Lang, key: &str) -> String {
    let tabs = table(lang);
    if let Some(v) = tabs.get(key) {
        return brand(v);
    }
    if lang != Lang::En {
        if let Some(v) = table(Lang::En).get(key) {
            return brand(v);
        }
    }
    key.to_string()
}

/// Look a key up and substitute `{name}` style parameters.
pub fn tf(lang: Lang, key: &str, args: &[(&str, &str)]) -> String {
    let mut s = t(lang, key);
    for (k, v) in args {
        s = s.replace(&format!("{{{}}}", k), v);
        // The original also uses positional `{error}`-style slots.
        s = s.replace(&format!("{{{}}}", k.to_ascii_uppercase()), v);
    }
    s
}

/// How many keys each bundle carries — used by the self-test.
pub fn key_count(lang: Lang) -> usize {
    table(lang).len()
}

/// Keys present in one bundle and missing from another, for the self-test.
pub fn diff(lang: Lang, against: Lang) -> Vec<String> {
    let a = table(lang);
    let b = table(against);
    let mut out: Vec<String> = a.keys().filter(|k| !b.contains_key(*k)).cloned().collect();
    out.sort();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_bundles_have_the_same_keys() {
        let n = key_count(Lang::ZhCn);
        assert_eq!(n, key_count(Lang::En), "en key count");
        assert_eq!(n, key_count(Lang::Ja), "ja key count");
        assert!(n >= 400, "expected the full bundle, got {}", n);
        assert!(diff(Lang::En, Lang::ZhCn).is_empty());
        assert!(diff(Lang::ZhCn, Lang::En).is_empty());
    }

    #[test]
    fn chinese_is_used_for_chinese() {
        assert_eq!(t(Lang::ZhCn, "nav.syncTasks"), "同步任务");
        assert_eq!(t(Lang::En, "nav.syncTasks"), "Sync Tasks");
        assert_eq!(t(Lang::Ja, "nav.syncTasks"), "同期タスク");
    }

    #[test]
    fn missing_key_returns_key() {
        assert_eq!(t(Lang::ZhCn, "no.such.key"), "no.such.key");
    }

    #[test]
    fn parameters_are_substituted() {
        let s = tf(
            Lang::ZhCn,
            "connection.nasMissing",
            &[("conn_type", "FnLan"), ("address", "1.2.3.4:5667")],
        );
        assert!(s.contains("FnLan"), "{}", s);
        assert!(s.contains("1.2.3.4:5667"), "{}", s);
        assert!(!s.contains("{address}"), "{}", s);
    }
}
