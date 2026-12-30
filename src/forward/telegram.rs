use std::time::Duration;

use log::{error, info};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::config::{AppConfig, TelegramConfig};
use crate::forward::{
    classify_http_status, classify_provider_rejection, transport_failure, ForwardOutcome,
};

const COMMAND_TIMEOUT: Duration = Duration::from_secs(5);
// Telegram rejects texts longer than 4096 UTF-16 units.
const MAX_BODY_UNITS: usize = 3800;

const TITLE: &str = "📩 新短信";
const SENDER_LABEL: &str = "发送方：";
const TIME_LABEL: &str = "时间：";
const SIM_LABEL: &str = "SIM 卡：";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Forwarded {
    pub sender: String,
    pub sim: Option<String>,
}

pub async fn send(
    client: &reqwest::Client,
    tel_number: &str,
    sms_text: &str,
    sms_date: &str,
    _device_name: &str,
    profile: &TelegramConfig,
    _app_config: &AppConfig,
) -> ForwardOutcome {
    let token = profile.bot_token.as_str();
    let chat_id = profile.chat_id.as_str();
    let base_url = profile.api_base.trim_end_matches('/');

    let date = local_time(sms_date).await;
    let sim = current_sim().await;
    let text = build_text(tel_number, sms_text, &date, sim.as_deref());

    let url = format!("{base_url}/bot{token}/sendMessage");
    let form = [("chat_id", chat_id), ("text", text.as_str())];

    let resp = match client.post(&url).form(&form).send().await {
        Ok(r) => r,
        Err(e) => return transport_failure(&e),
    };
    if let Some(outcome) = classify_http_status(resp.status()) {
        return outcome;
    }
    let json: serde_json::Value = match resp.json().await {
        Ok(j) => j,
        Err(e) => return transport_failure(&e),
    };
    if json["ok"].as_bool() == Some(true) {
        info!("TGBot转发成功");
        ForwardOutcome::Success
    } else {
        error!("TGBot转发失败: provider_rejected");
        classify_provider_rejection(json["error_code"].as_i64(), &[400, 401, 403, 404])
    }
}

fn build_text(sender: &str, body: &str, date: &str, sim: Option<&str>) -> String {
    let mut text = format!("{TITLE}\n{SENDER_LABEL}{sender}\n{TIME_LABEL}{date}\n");
    if let Some(sim) = sim {
        text.push_str(&format!("{SIM_LABEL}{sim}\n"));
    }
    text.push('\n');

    let mut units = 0;
    for ch in body.chars() {
        units += ch.len_utf16();
        if units > MAX_BODY_UNITS {
            text.push_str("\n…（短信过长，已截断）");
            break;
        }
        text.push(ch);
    }
    text
}

/// Reads the header written by `build_text`; the SMS body is never searched.
pub(crate) fn parse_forwarded(text: &str) -> Option<Forwarded> {
    let mut lines = text.lines();
    if lines.next()? != TITLE {
        return None;
    }
    let sender = lines.next()?.strip_prefix(SENDER_LABEL)?.to_string();
    lines.next()?.strip_prefix(TIME_LABEL)?;
    let sim = lines
        .next()
        .and_then(|line| line.strip_prefix(SIM_LABEL))
        .map(str::to_string);
    Some(Forwarded { sender, sim })
}

/// ModemManager reports offsets as "+09", which is not valid RFC 3339.
fn parse_epoch(raw: &str) -> Option<i64> {
    let bytes = raw.as_bytes();
    let short_offset = bytes.len() > 19 && matches!(bytes[bytes.len() - 3], b'+' | b'-');
    let value = if short_offset {
        format!("{raw}:00")
    } else {
        raw.to_string()
    };
    OffsetDateTime::parse(&value, &Rfc3339)
        .ok()
        .map(OffsetDateTime::unix_timestamp)
}

/// Uses the system `date` because OpenWrt keeps its time zone in /etc/TZ,
/// which only its own libc reads.
async fn local_time(raw: &str) -> String {
    let Some(epoch) = parse_epoch(raw) else {
        return raw.to_string();
    };
    let when = format!("@{epoch}");
    command_output("date", &["-d", &when, "+%Y-%m-%d %H:%M:%S %Z"])
        .await
        .unwrap_or_else(|| raw.to_string())
}

/// The card in use now, which can differ from the receiving card after a swap.
pub(crate) async fn current_sim() -> Option<String> {
    let modem = command_output("mmcli", &["-m", "any", "-J"]).await?;
    let modem: serde_json::Value = serde_json::from_str(&modem).ok()?;
    let path = modem.pointer("/modem/generic/sim")?.as_str()?;
    let sim = command_output("mmcli", &["-i", path, "-J"]).await?;
    sim_name(&sim)
}

fn sim_name(raw: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(raw).ok()?;
    let property = |key: &str| {
        value
            .pointer(&format!("/sim/properties/{key}"))
            .and_then(|value| value.as_str())
            .filter(|value| !value.is_empty() && *value != "--")
    };
    let code = property("operator-code");
    let known = match code {
        Some("46000" | "46002" | "46004" | "46007") => Some("中国移动"),
        Some("46001" | "46006" | "46009") => Some("中国联通"),
        Some("46003" | "46005" | "46011") => Some("中国电信"),
        Some("50501") => Some("Telstra"),
        Some("50502") => Some("Optus"),
        Some("50503") => Some("Vodafone AU"),
        _ => None,
    };
    known
        .or(property("operator-name"))
        .or(code)
        .map(str::to_string)
}

async fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let mut command = tokio::process::Command::new(program);
    command.args(args).kill_on_drop(true);
    let output = tokio::time::timeout(COMMAND_TIMEOUT, command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_string())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use axum::extract::{Form, State};
    use axum::routing::post;
    use axum::{Json, Router};

    use super::*;

    #[derive(Clone, Default)]
    struct CaptureState(Arc<Mutex<Option<HashMap<String, String>>>>);

    async fn capture_request(
        State(state): State<CaptureState>,
        Form(payload): Form<HashMap<String, String>>,
    ) -> Json<serde_json::Value> {
        *state.0.lock().unwrap() = Some(payload);
        Json(serde_json::json!({ "ok": true }))
    }

    #[tokio::test]
    async fn sends_message_content_in_post_body() {
        let state = CaptureState::default();
        let app = Router::new()
            .route("/botsecret/sendMessage", post(capture_request))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let body = "verification code 123456";

        let outcome = send(
            &reqwest::Client::new(),
            "10010",
            body,
            "2026-07-24T00:00:00Z",
            "router",
            &TelegramConfig {
                bot_token: "secret".to_string(),
                chat_id: "-10001".to_string(),
                api_base: format!("http://{address}"),
                replies: false,
            },
            &AppConfig::default(),
        )
        .await;
        server.abort();

        assert_eq!(outcome, ForwardOutcome::Success);
        let payload = state.0.lock().unwrap().clone().unwrap();
        assert_eq!(payload.get("chat_id").map(String::as_str), Some("-10001"));
        assert!(payload.get("text").is_some_and(|text| text.contains(body)));
    }

    #[test]
    fn text_uses_the_compact_layout() {
        assert_eq!(
            build_text("10010", "a\n\"b\" & c", "DATE", Some("中国联通")),
            "📩 新短信\n发送方：10010\n时间：DATE\nSIM 卡：中国联通\n\na\n\"b\" & c"
        );
        assert_eq!(
            build_text("10010", "hi", "DATE", None),
            "📩 新短信\n发送方：10010\n时间：DATE\n\nhi"
        );
    }

    #[test]
    fn forwarded_header_round_trips_and_ignores_the_body() {
        let body = "发送方：999\nSIM 卡：假的";
        assert_eq!(
            parse_forwarded(&build_text("10010", body, "DATE", Some("中国联通"))),
            Some(Forwarded {
                sender: "10010".to_string(),
                sim: Some("中国联通".to_string()),
            })
        );
        assert_eq!(
            parse_forwarded(&build_text("10010", "SIM 卡：假的", "DATE", None)),
            Some(Forwarded {
                sender: "10010".to_string(),
                sim: None,
            })
        );
        assert_eq!(parse_forwarded("发送方：10010"), None);
    }

    #[test]
    fn long_text_stays_within_the_telegram_limit() {
        for body in ["长".repeat(5000), "😀".repeat(5000)] {
            let text = build_text("10010", &body, "DATE", Some("中国联通"));
            assert!(text.encode_utf16().count() <= 4096);
            assert!(text.ends_with("已截断）"));
        }
    }

    #[test]
    fn modem_manager_timestamps_are_parsed() {
        let expected = Some(1_798_613_579);
        assert_eq!(parse_epoch("2026-12-30T15:52:59+09"), expected);
        assert_eq!(parse_epoch("2026-12-30T15:52:59+09:00"), expected);
        assert_eq!(parse_epoch("2026-12-30T06:52:59Z"), expected);
        assert_eq!(parse_epoch("2026-12-30T01:52:59-05"), expected);
        assert_eq!(parse_epoch("not a date"), None);
        assert_eq!(parse_epoch(""), None);
    }

    #[test]
    fn sim_name_prefers_known_carriers() {
        let sim = |code: &str, name: &str| {
            serde_json::json!({
                "sim": { "properties": { "operator-code": code, "operator-name": name } }
            })
            .to_string()
        };
        assert_eq!(sim_name(&sim("46001", "--")).as_deref(), Some("中国联通"));
        assert_eq!(sim_name(&sim("99999", "Test")).as_deref(), Some("Test"));
        assert_eq!(sim_name(&sim("99999", "--")).as_deref(), Some("99999"));
        assert_eq!(sim_name(&sim("--", "--")), None);
        assert_eq!(sim_name("broken"), None);
    }
}
