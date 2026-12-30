//! Sends an SMS when the owner replies to a forwarded message in Telegram.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use serde_json::{json, Value};
use time::OffsetDateTime;
use tokio::task::JoinSet;

use crate::config::{AppConfig, ChannelProfile, TelegramConfig};
use crate::forward::telegram::{current_sim, parse_forwarded};
use crate::forward::transport_failure;
use crate::message::MessageSource;
use crate::messaging::{Messaging, SendMessage, SendOutcome};

const POLL_SECS: u64 = 50;
const RETRY_DELAY: Duration = Duration::from_secs(15);
const MAX_AGE_SECS: u64 = 600;
const MAX_PARTS: usize = 5;

const HELP: &str = "没有发送。要回短信，请引用“📩 新短信”那条消息再回复。";
const EXPIRED: &str = "没有发送：这条回复送到网关时已超过 10 分钟。还要发的话，请重新回复一次。";
const TEXT_ONLY: &str = "没有发送：短信只支持文字。";
const NOT_A_NUMBER: &str = "没有发送：对方显示的是名称，不是号码，没法回复。";
const TOO_LONG: &str = "没有发送：内容太长，会拆成超过 5 条。请缩短后重新回复。";
const SIM_UNKNOWN: &str =
    "没有发送：没法确认收到短信的卡和现在插的卡是不是同一张。请到短信网页发送。";
const UNCERTAIN: &str = "⏳ 还不确定有没有发出。请先到短信网页查看，不要马上重发。";
const ERROR: &str = "⚠️ 发送时出错，可能没有发出。请先到短信网页查看，再决定要不要重发。";

type SimLookup = fn() -> Pin<Box<dyn Future<Output = Option<String>> + Send>>;

#[derive(Debug, PartialEq, Eq)]
enum Action {
    Ignore,
    Answer(&'static str),
    Send(Reply),
}

#[derive(Debug, PartialEq, Eq)]
struct Reply {
    phone_number: String,
    body: String,
    sim: Option<String>,
    parts: usize,
}

struct ReplyWorker {
    client: reqwest::Client,
    messaging: Messaging,
    telegram: TelegramConfig,
    modem_path: String,
    sim_lookup: SimLookup,
}

/// Never returns while a worker is alive, or when no profile enables replies.
pub async fn run(config: &AppConfig, client: &reqwest::Client, messaging: &Messaging) {
    let mut workers = JoinSet::new();
    for profile in config.enabled_profiles().unwrap_or_default() {
        let ChannelProfile::Telegram {
            config: telegram, ..
        } = profile
        else {
            continue;
        };
        if !telegram.replies {
            continue;
        }
        let worker = ReplyWorker {
            client: client.clone(),
            messaging: messaging.clone(),
            telegram,
            modem_path: config.app.modem_path.clone(),
            sim_lookup: || Box::pin(current_sim()),
        };
        workers.spawn(async move { worker.run().await });
    }
    if workers.is_empty() {
        std::future::pending::<()>().await;
    }
    workers.join_next().await;
}

impl ReplyWorker {
    async fn run(&self) {
        log::info!("telegram replies: listening");
        let mut offset = None;
        let mut failing = false;
        loop {
            match self.poll(offset).await {
                Ok(updates) => {
                    if failing {
                        log::info!("telegram replies: connection recovered");
                        failing = false;
                    }
                    for update in updates {
                        let now = OffsetDateTime::now_utc().unix_timestamp();
                        self.handle(&update, now).await;
                        // The next poll confirms this update. After a crash Telegram
                        // repeats it and the idempotency key prevents a second SMS.
                        if let Some(id) = update["update_id"].as_i64() {
                            offset = Some(id + 1);
                        }
                    }
                }
                Err(code) => {
                    if !failing {
                        log::warn!("telegram replies: polling failed: {code}");
                        failing = true;
                    }
                    tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        }
    }

    async fn poll(&self, offset: Option<i64>) -> Result<Vec<Value>, String> {
        let mut request = json!({ "timeout": POLL_SECS, "allowed_updates": ["message"] });
        if let Some(offset) = offset {
            request["offset"] = json!(offset);
        }
        let mut response = self
            .call("getUpdates", &request, Duration::from_secs(POLL_SECS + 15))
            .await?;
        match response.get_mut("result").map(Value::take) {
            Some(Value::Array(updates)) => Ok(updates),
            _ => Err("invalid_response".to_string()),
        }
    }

    /// Errors carry only a code, because the request URL contains the bot token.
    async fn call(&self, method: &str, body: &Value, timeout: Duration) -> Result<Value, String> {
        let base_url = self.telegram.api_base.trim_end_matches('/');
        let token = &self.telegram.bot_token;
        let response = self
            .client
            .post(format!("{base_url}/bot{token}/{method}"))
            .timeout(timeout)
            .json(body)
            .send()
            .await
            .map_err(|error| format!("{:?}", transport_failure(&error)))?;
        if !response.status().is_success() {
            return Err(format!("http_status_{}", response.status().as_u16()));
        }
        response
            .json()
            .await
            .map_err(|error| format!("{:?}", transport_failure(&error)))
    }

    async fn handle(&self, update: &Value, now: i64) {
        let message_id = update["message"]["message_id"].as_i64().unwrap_or(0);
        let answer = match plan(update, &self.telegram, now) {
            Action::Ignore => return,
            Action::Answer(answer) => answer.to_string(),
            Action::Send(reply) => self.send(reply, message_id).await,
        };
        self.answer(message_id, &answer).await;
    }

    async fn send(&self, reply: Reply, message_id: i64) -> String {
        let current = (self.sim_lookup)().await;
        match (&reply.sim, &current) {
            (Some(received), Some(current)) if received == current => {}
            (Some(received), Some(current)) => {
                return format!(
                    "没有发送：这条短信是{received}收到的，现在插的是{current}。请换回卡再回复。"
                );
            }
            _ => return SIM_UNKNOWN.to_string(),
        }

        let bot_id = bot_id(&self.telegram).unwrap_or(0);
        let outcome = self
            .messaging
            .send(SendMessage {
                modem_path: self.modem_path.clone(),
                phone_number: reply.phone_number.clone(),
                body: reply.body,
                source: MessageSource::Web,
                idempotency_key: Some(format!("telegram:{bot_id}:{message_id}")),
            })
            .await;
        match outcome {
            Ok(SendOutcome::Sent(_)) => {
                log::info!("telegram reply: sent");
                let parts = match reply.parts {
                    1 => String::new(),
                    parts => format!("（拆成 {parts} 条）"),
                };
                format!("✅ 已发送给 {}{parts}", reply.phone_number)
            }
            Ok(SendOutcome::Failed(message)) => {
                log::warn!("telegram reply: failed");
                let reason: String = message
                    .error
                    .as_deref()
                    .unwrap_or("未知")
                    .chars()
                    .take(200)
                    .collect();
                format!("❌ 发送失败，不会自动重发。\n原因：{reason}")
            }
            Ok(SendOutcome::Pending(_)) => {
                log::warn!("telegram reply: outcome unknown");
                UNCERTAIN.to_string()
            }
            Err(_) => {
                log::error!("telegram reply: internal error");
                ERROR.to_string()
            }
        }
    }

    async fn answer(&self, message_id: i64, text: &str) {
        let request = json!({
            "chat_id": self.telegram.chat_id.trim(),
            "text": text,
            "reply_parameters": {
                "message_id": message_id,
                "allow_sending_without_reply": true,
            },
        });
        for attempt in 1..=3u64 {
            match self
                .call("sendMessage", &request, Duration::from_secs(15))
                .await
            {
                Ok(_) => return,
                Err(code) => log::warn!("telegram reply: answer attempt {attempt} failed: {code}"),
            }
            tokio::time::sleep(Duration::from_secs(attempt * 2)).await;
        }
    }
}

fn bot_id(config: &TelegramConfig) -> Option<i64> {
    config.bot_token.trim().split(':').next()?.parse().ok()
}

fn plan(update: &Value, config: &TelegramConfig, now: i64) -> Action {
    let message = &update["message"];
    // In a private chat the chat ID is also the user ID, so groups never match.
    let Ok(owner) = config.chat_id.trim().parse::<i64>() else {
        return Action::Ignore;
    };
    if message["chat"]["type"].as_str() != Some("private")
        || message["chat"]["id"].as_i64() != Some(owner)
        || message["from"]["id"].as_i64() != Some(owner)
    {
        return Action::Ignore;
    }

    let expired = message["date"]
        .as_i64()
        .is_none_or(|date| now.abs_diff(date) > MAX_AGE_SECS);
    let quoted = &message["reply_to_message"];
    if quoted.is_null() {
        return if expired {
            Action::Ignore
        } else {
            Action::Answer(HELP)
        };
    }
    // Trust the sender line only in messages this bot wrote itself.
    let bot = bot_id(config);
    if bot.is_none() || quoted["from"]["id"].as_i64() != bot {
        return Action::Answer(HELP);
    }
    let Some(forwarded) = quoted["text"].as_str().and_then(parse_forwarded) else {
        return Action::Answer(HELP);
    };
    if expired {
        return Action::Answer(EXPIRED);
    }
    let Some(body) = message["text"]
        .as_str()
        .filter(|text| !text.trim().is_empty())
    else {
        return Action::Answer(TEXT_ONLY);
    };
    if !is_phone_number(&forwarded.sender) {
        return Action::Answer(NOT_A_NUMBER);
    }
    let parts = sms_parts(body);
    if parts > MAX_PARTS {
        return Action::Answer(TOO_LONG);
    }
    Action::Send(Reply {
        phone_number: forwarded.sender,
        body: body.to_string(),
        sim: forwarded.sim,
        parts,
    })
}

fn is_phone_number(value: &str) -> bool {
    let digits = value.strip_prefix('+').unwrap_or(value);
    (3..=20).contains(&digits.len()) && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// Counts billed parts. Any character outside plain ASCII is assumed to need
/// UCS-2, so the count can be too high but not too low.
fn sms_parts(body: &str) -> usize {
    let gsm = body
        .chars()
        .all(|ch| ch == '\n' || (' '..='~').contains(&ch) && ch != '`');
    let (units, single, multi) = if gsm {
        let extended = body.chars().filter(|ch| "[]{}\\^~|".contains(*ch)).count();
        (body.len() + extended, 160, 153)
    } else {
        (body.encode_utf16().count(), 70, 67)
    };
    if units <= single {
        1
    } else {
        units.div_ceil(multi)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use axum::extract::State;
    use axum::routing::post;
    use axum::{Json, Router};

    use super::*;
    use crate::dbus::{ModemSmsState, PreparedSms, SendAttemptOutcome, SmsSender};
    use crate::delivery::DeliveryWakeup;
    use crate::events::EventBus;
    use crate::persistence::Store;

    const NOW: i64 = 1_798_613_579;
    const FORWARDED: &str =
        "📩 新短信\n发送方：10010\n时间：2026-12-30 17:52:59 AEDT\nSIM 卡：中国联通\n\n你好";

    fn config() -> TelegramConfig {
        TelegramConfig {
            bot_token: "777:secret".to_string(),
            chat_id: "42".to_string(),
            replies: true,
            ..TelegramConfig::default()
        }
    }

    fn update(text: &str, quoted: Option<&str>) -> Value {
        let mut message = json!({
            "message_id": 9,
            "date": NOW,
            "chat": { "id": 42, "type": "private" },
            "from": { "id": 42 },
            "text": text,
        });
        if let Some(quoted) = quoted {
            message["reply_to_message"] = json!({ "from": { "id": 777 }, "text": quoted });
        }
        json!({ "update_id": 1, "message": message })
    }

    #[test]
    fn a_quoted_reply_becomes_an_sms() {
        assert_eq!(
            plan(&update("收到", Some(FORWARDED)), &config(), NOW),
            Action::Send(Reply {
                phone_number: "10010".to_string(),
                body: "收到".to_string(),
                sim: Some("中国联通".to_string()),
                parts: 1,
            })
        );
    }

    #[test]
    fn other_people_and_groups_are_ignored() {
        let mut other = update("hi", Some(FORWARDED));
        other["message"]["from"]["id"] = json!(43);
        assert_eq!(plan(&other, &config(), NOW), Action::Ignore);

        let mut chat = update("hi", Some(FORWARDED));
        chat["message"]["chat"]["id"] = json!(43);
        assert_eq!(plan(&chat, &config(), NOW), Action::Ignore);

        let mut group = update("hi", Some(FORWARDED));
        group["message"]["chat"]["type"] = json!("group");
        assert_eq!(plan(&group, &config(), NOW), Action::Ignore);
        assert_eq!(
            plan(&json!({ "update_id": 1 }), &config(), NOW),
            Action::Ignore
        );
    }

    #[test]
    fn unsafe_replies_are_refused() {
        let answer = |update: &Value, now: i64| match plan(update, &config(), now) {
            Action::Answer(answer) => answer,
            other => panic!("unexpected action: {other:?}"),
        };
        assert_eq!(answer(&update("hi", None), NOW), HELP);
        assert_eq!(answer(&update("hi", Some("✅ 已发送给 10010")), NOW), HELP);
        assert_eq!(answer(&update("hi", Some(FORWARDED)), NOW + 601), EXPIRED);
        assert_eq!(answer(&update("hi", Some(FORWARDED)), NOW - 601), EXPIRED);
        assert_eq!(
            plan(&update("hi", None), &config(), NOW + 601),
            Action::Ignore
        );

        let mut forged = update("hi", Some(FORWARDED));
        forged["message"]["reply_to_message"]["from"]["id"] = json!(42);
        assert_eq!(answer(&forged, NOW), HELP);

        let mut photo = update("", Some(FORWARDED));
        photo["message"].as_object_mut().unwrap().remove("text");
        assert_eq!(answer(&photo, NOW), TEXT_ONLY);

        let named = FORWARDED.replace("10010", "Vodafone");
        assert_eq!(answer(&update("hi", Some(&named)), NOW), NOT_A_NUMBER);
        let long = "长".repeat(67 * 5 + 1);
        assert_eq!(answer(&update(&long, Some(FORWARDED)), NOW), TOO_LONG);
    }

    #[test]
    fn parts_follow_sms_limits() {
        assert_eq!(sms_parts(&"a".repeat(160)), 1);
        assert_eq!(sms_parts(&"a".repeat(161)), 2);
        assert_eq!(sms_parts(&"[".repeat(81)), 2);
        assert_eq!(sms_parts(&"长".repeat(70)), 1);
        assert_eq!(sms_parts(&"长".repeat(71)), 2);
        assert_eq!(sms_parts(&"😀".repeat(36)), 2);
    }

    struct FakeSender {
        sent: Arc<AtomicUsize>,
        accept: bool,
    }

    impl SmsSender for FakeSender {
        fn prepare<'a>(
            &'a self,
            _modem_path: &'a str,
            tel_number: &'a str,
            sms_text: &'a str,
        ) -> Pin<Box<dyn Future<Output = anyhow::Result<PreparedSms>> + Send + 'a>> {
            assert_eq!((tel_number, sms_text), ("10010", "收到"));
            Box::pin(async {
                Ok(PreparedSms {
                    modem_sms_path: "/org/freedesktop/ModemManager1/SMS/1".to_string(),
                })
            })
        }

        fn send_prepared<'a>(
            &'a self,
            _modem_sms_path: &'a str,
        ) -> Pin<Box<dyn Future<Output = SendAttemptOutcome> + Send + 'a>> {
            self.sent.fetch_add(1, Ordering::SeqCst);
            let accept = self.accept;
            Box::pin(async move {
                if accept {
                    SendAttemptOutcome::Accepted
                } else {
                    SendAttemptOutcome::Rejected(anyhow::anyhow!("no network"))
                }
            })
        }

        fn sms_state<'a>(
            &'a self,
            _modem_sms_path: &'a str,
        ) -> Pin<Box<dyn Future<Output = anyhow::Result<ModemSmsState>> + Send + 'a>> {
            Box::pin(async { Ok(ModemSmsState::Sent) })
        }
    }

    async fn deliver(accept: bool, sim_lookup: SimLookup, times: usize) -> (usize, Vec<Value>) {
        type Answers = Arc<Mutex<Vec<Value>>>;
        async fn capture(State(answers): State<Answers>, Json(body): Json<Value>) -> Json<Value> {
            answers.lock().unwrap().push(body);
            Json(json!({ "ok": true }))
        }
        let answers = Answers::default();
        let app = Router::new()
            .route("/bot777:secret/sendMessage", post(capture))
            .with_state(answers.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let sent = Arc::new(AtomicUsize::new(0));
        let worker = ReplyWorker {
            client: reqwest::Client::new(),
            messaging: Messaging::new(
                Store::open_in_memory().unwrap(),
                EventBus::new(),
                DeliveryWakeup::new(),
                Arc::new(FakeSender {
                    sent: sent.clone(),
                    accept,
                }),
            ),
            telegram: TelegramConfig {
                api_base: format!("http://{address}"),
                ..config()
            },
            modem_path: "/org/freedesktop/ModemManager1/Modem/0".to_string(),
            sim_lookup,
        };
        for _ in 0..times {
            worker.handle(&update("收到", Some(FORWARDED)), NOW).await;
        }
        server.abort();
        let answers = answers.lock().unwrap().clone();
        (sent.load(Ordering::SeqCst), answers)
    }

    #[tokio::test]
    async fn a_repeated_update_sends_only_one_sms() {
        let (sent, answers) =
            deliver(true, || Box::pin(async { Some("中国联通".to_string()) }), 2).await;
        assert_eq!(sent, 1);
        assert_eq!(answers.len(), 2);
        assert_eq!(answers[0]["text"], "✅ 已发送给 10010");
        assert_eq!(answers[0]["chat_id"], "42");
        assert_eq!(answers[0]["reply_parameters"]["message_id"], 9);
    }

    #[tokio::test]
    async fn a_rejected_sms_is_reported() {
        let (sent, answers) = deliver(
            false,
            || Box::pin(async { Some("中国联通".to_string()) }),
            1,
        )
        .await;
        assert_eq!(sent, 1);
        assert!(answers[0]["text"].as_str().unwrap().contains("no network"));
    }

    #[tokio::test]
    async fn a_different_or_unknown_sim_sends_nothing() {
        let (sent, answers) =
            deliver(true, || Box::pin(async { Some("Telstra".to_string()) }), 1).await;
        assert_eq!(sent, 0);
        assert!(answers[0]["text"].as_str().unwrap().contains("Telstra"));

        let (sent, answers) = deliver(true, || Box::pin(async { None }), 1).await;
        assert_eq!(sent, 0);
        assert_eq!(answers[0]["text"], SIM_UNKNOWN);
    }
}
