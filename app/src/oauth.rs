//! NAS webpage authorization, adapted from xmlijian/fn-sync-linux-unofficial.
//! Upstream commit 9c2a0d59c6fc39acb568a35344146ae743c2d38a, GPL-3.0.
//! See app/licenses/NOTICE.md and fn-sync-linux-unofficial-GPL-3.0.txt.

use crate::session::ConnectForm;
use serde_json::Value;

mod proxy;
pub use proxy::OauthProxy;

#[cfg(test)]
#[path = "oauth/proxy_tests.rs"]
mod proxy_tests;

#[cfg(test)]
#[path = "oauth/live_tests.rs"]
mod live_tests;

fn auth_form(data: &Value, mut form: ConnectForm) -> Result<ConnectForm, &'static str> {
    let data = data
        .get("data")
        .filter(|value| value.is_object())
        .unwrap_or(data);
    let string = |keys: &[&str]| -> String {
        keys.iter()
            .find_map(|key| {
                data.get(*key).and_then(|value| match value {
                    Value::String(text) if !text.is_empty() => Some(text.clone()),
                    Value::Number(number) => Some(number.to_string()),
                    _ => None,
                })
            })
            .unwrap_or_default()
    };
    form.username = string(&["user", "username", "account"]);
    form.uid = string(&["uid", "user_id", "userid"]);
    form.token = string(&["token", "access_token"]);
    form.secret = string(&["secret"]);
    form.long_token = string(&["long_token", "longToken", "refresh_token"]);
    form.cookie = string(&["cookie"]);
    form.server_machine_id = string(&["server_machine_id", "machine_id", "machineId", "nas_id"]);
    form.password.clear();
    if form.username.trim().is_empty()
        || form.uid.parse::<u64>().is_err()
        || form.token.is_empty()
        || form.secret.is_empty()
    {
        return Err("oauth.invalidResult");
    }
    Ok(form)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webpage_credentials_keep_the_selected_server_and_local_device_id() {
        let draft = ConnectForm {
            address: "nas.example:7567".into(),
            https: true,
            port: 7567,
            accept_self_signed: false,
            machine_id: "local-device".into(),
            ..ConnectForm::default()
        };
        let result = auth_form(
            &serde_json::json!({
                "user": "admin", "uid": 7, "access_token": "t", "secret": "s",
                "longToken": "lt", "cookie": "c", "machineId": "nas-device",
                "address": "attacker.example", "password": "ignored"
            }),
            draft,
        )
        .expect("webpage credentials must be accepted without a password");
        assert_eq!(result.address, "nas.example:7567");
        assert_eq!(result.port, 7567);
        assert!(!result.accept_self_signed);
        assert_eq!(result.machine_id, "local-device");
        assert_eq!(result.server_machine_id, "nas-device");
        assert_eq!(result.username, "admin");
        assert_eq!(result.uid, "7");
        assert_eq!(result.token, "t");
        assert_eq!(result.long_token, "lt");
        assert!(result.password.is_empty());
    }

    #[test]
    fn incomplete_webpage_results_are_rejected() {
        for value in [
            serde_json::json!({}),
            serde_json::json!({"token":"t"}),
            serde_json::json!({"user":"admin", "uid":7, "token":"t"}),
        ] {
            assert!(auth_form(&value, ConnectForm::default()).is_err());
        }
    }
}
