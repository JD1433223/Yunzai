use futures_util::{SinkExt, StreamExt, future::BoxFuture};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader},
    process::{Child, ChildStderr, Command, Stdio},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest, http::StatusCode},
};
use trss_rust_plugins::{
    Host, PluginError, Turn,
    ai_chat::{AiChat, Provider},
};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Binary(Child, Option<BufReader<ChildStderr>>);
impl Drop for Binary {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn launch(allowed_users: Option<&str>) -> (Binary, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_trss-rust-plugins"));
    cmd.env_remove("RUST_AI_ALLOW_GROUPS")
        .env_remove("RUST_AI_ALLOW_USERS");
    if let Some(ids) = allowed_users {
        cmd.env("RUST_AI_ALLOW_USERS", ids);
    }
    let mut process = Binary(
        cmd.env("RUST_PLUGINS_BIND", "127.0.0.1:0")
            .env("RUST_PLUGINS_TOKEN", "fixture-only")
            .env("RUST_AI_PROVIDER", "fake")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
        None,
    );
    let mut line = String::new();
    let mut reader = BufReader::new(process.0.stderr.take().unwrap());
    reader.read_line(&mut line).unwrap();
    process.1 = Some(reader);
    let url = line
        .trim()
        .strip_prefix("native Rust plugins listening at ")
        .unwrap()
        .to_owned();
    (process, url)
}

async fn dial(url: &str, bot: u64) -> Client {
    let mut request = url.into_client_request().unwrap();
    request
        .headers_mut()
        .insert("authorization", "Bearer fixture-only".parse().unwrap());
    request
        .headers_mut()
        .insert("x-self-id", bot.to_string().parse().unwrap());
    connect_async(request).await.unwrap().0
}

async fn send(ws: &mut Client, data: Value) {
    ws.send(Message::Text(data.to_string().into()))
        .await
        .unwrap();
}

fn event(bot: u64, user: u64, message: i64, group: Option<u64>, prompt: &str) -> Value {
    let mut value = json!({
        "post_type": "message", "message_type": "private", "sub_type": "friend",
        "time": 1, "self_id": bot, "user_id": user.to_string(), "message_id": message,
        "message": [{"type": "text", "data": {"text": prompt}}]
    });
    if let Some(group) = group {
        value["message_type"] = json!("group");
        value["sub_type"] = json!("normal");
        value["group_id"] = json!(group);
    }
    value
}

async fn action(ws: &mut Client) -> Value {
    let frame = timeout(Duration::from_secs(3), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let data: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(data["action"], "send_msg");
    assert!(data["echo"].is_string());
    data
}

async fn acknowledge(ws: &mut Client, data: &Value, ok: bool) {
    let (status, code) = if ok { ("ok", 0) } else { ("failed", 100) };
    send(
        ws,
        json!({"status": status, "retcode": code, "echo": data["echo"]}),
    )
    .await;
}

fn text(data: &Value) -> &str {
    data["params"]["message"][0]["data"]["text"]
        .as_str()
        .unwrap()
}

async fn no_reply(ws: &mut Client) {
    assert!(
        timeout(Duration::from_millis(120), ws.next())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn binary_auth_routing_scope_and_dedup() {
    let (_process, url) = launch(None);
    for (endpoint, token, code) in [
        (
            url.replace("/OneBotv11", "/wrong"),
            "fixture-only",
            StatusCode::NOT_FOUND,
        ),
        (url.clone(), "wrong", StatusCode::UNAUTHORIZED),
    ] {
        let mut request = endpoint.into_client_request().unwrap();
        request
            .headers_mut()
            .insert("authorization", format!("Bearer {token}").parse().unwrap());
        match connect_async(request).await {
            Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                assert_eq!(response.status(), code)
            }
            _ => panic!("expected an HTTP handshake rejection"),
        }
    }

    let mut first = dial(&url, 9).await;
    send(&mut first, json!({"post_type":"meta_event","meta_event_type":"lifecycle","sub_type":"connect","self_id":9})).await;
    send(&mut first, event(9, 11, 90, None, "ordinary chat")).await;
    send(&mut first, event(10, 11, 91, None, "#ai wrong bot")).await;
    send(&mut first, event(9, 9, 92, None, "#ai self message")).await;
    let mut temporary = event(9, 11, 93, None, "#ai no temporary session");
    temporary["sub_type"] = json!("group");
    send(&mut first, temporary).await;
    no_reply(&mut first).await;

    let original = event(9, 11, 1, Some(11), "#ai 第一条群消息");
    send(&mut first, original.clone()).await;
    let group = action(&mut first).await;
    assert_eq!(group["params"]["group_id"], 11);
    assert!(group["params"]["user_id"].is_null());
    assert_eq!(text(&group), "[离线演示，历史 0 轮] 第一条群消息");
    acknowledge(&mut first, &group, true).await;
    send(&mut first, original.clone()).await;
    no_reply(&mut first).await;

    send(&mut first, event(9, 12, 2, Some(11), "#ai 同群的另一个人")).await;
    let shared_group = action(&mut first).await;
    assert_eq!(text(&shared_group), "[离线演示，历史 1 轮] 同群的另一个人");
    acknowledge(&mut first, &shared_group, true).await;

    for (id, group, msg) in [(11, None, 1), (12, None, 1), (12, Some(12), 1)] {
        send(&mut first, event(9, id, msg, group, "#ai 隔离")).await;
        let response = action(&mut first).await;
        assert_eq!(text(&response), "[离线演示，历史 0 轮] 隔离");
        if group.is_none() {
            assert_eq!(response["params"]["user_id"], id);
            assert!(response["params"]["group_id"].is_null());
        }
        acknowledge(&mut first, &response, false).await;
    }

    send(
        &mut first,
        event(9, 11, 33, None, "#ai 失败的上一轮不入历史"),
    )
    .await;
    let response = action(&mut first).await;
    assert_eq!(
        text(&response),
        "[离线演示，历史 0 轮] 失败的上一轮不入历史"
    );
    acknowledge(&mut first, &response, true).await;

    let mut second = dial(&url, 10).await;
    send(&mut second, event(10, 11, 1, Some(11), "#ai 另一个机器人")).await;
    let response = action(&mut second).await;
    assert_eq!(text(&response), "[离线演示，历史 0 轮] 另一个机器人");
    assert_ne!(response["echo"], group["echo"]);

    let mut reconnect = dial(&url, 9).await;
    send(&mut reconnect, original).await;
    no_reply(&mut reconnect).await;
    send(
        &mut reconnect,
        event(9, 11, 4, Some(11), "#ai 重连后的新消息"),
    )
    .await;
    let after_reconnect = action(&mut reconnect).await;
    assert_eq!(
        text(&after_reconnect),
        "[离线演示，历史 2 轮] 重连后的新消息"
    );
}

struct TimeoutProvider;
impl Provider for TimeoutProvider {
    fn complete(
        &self,
        prompt: String,
        history: Vec<Turn>,
    ) -> BoxFuture<'_, Result<String, PluginError>> {
        Box::pin(async move {
            if prompt == "slow" {
                std::future::pending::<()>().await;
            }
            Ok(format!("history={}", history.len()))
        })
    }
}

#[tokio::test]
async fn timed_out_provider_does_not_block_other_conversations_or_write_history() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/OneBotv11", listener.local_addr().unwrap());
    let mut host =
        Host::new(Some("fixture-only".to_owned())).with_plugin_timeout(Duration::from_millis(500));
    host.register(AiChat::new(TimeoutProvider)).unwrap();
    let handle = tokio::spawn(host.serve(listener));
    let mut ws = dial(&url, 9).await;
    send(&mut ws, event(9, 11, 1, None, "#ai slow")).await;
    send(&mut ws, event(9, 12, 1, None, "#ai fast")).await;
    let fast = action(&mut ws).await;
    assert_eq!(fast["params"]["user_id"], 12);
    assert_eq!(text(&fast), "history=0");
    acknowledge(&mut ws, &fast, true).await;
    let slow = action(&mut ws).await;
    assert_eq!(slow["params"]["user_id"], 11);
    assert_eq!(text(&slow), "AI 响应超时，请稍后再试。");
    acknowledge(&mut ws, &slow, true).await;
    send(&mut ws, event(9, 11, 2, None, "#ai fast")).await;
    assert_eq!(text(&action(&mut ws).await), "history=0");
    handle.abort();
}

#[tokio::test]
async fn configured_allowlist_does_not_treat_groups_as_private_users() {
    let (_process, url) = launch(Some("11"));
    let mut ws = dial(&url, 9).await;
    send(
        &mut ws,
        event(9, 11, 1, Some(11), "#ai group with the same id"),
    )
    .await;
    send(
        &mut ws,
        event(9, 12, 1, None, "#ai unapproved private user"),
    )
    .await;
    no_reply(&mut ws).await;
    send(&mut ws, event(9, 11, 1, None, "#ai approved private user")).await;
    assert_eq!(action(&mut ws).await["params"]["user_id"], 11);
}

#[test]
fn configured_listener_refuses_to_start_without_token() {
    let output = Command::new(env!("CARGO_BIN_EXE_trss-rust-plugins"))
        .env("RUST_PLUGINS_BIND", "127.0.0.1:0")
        .env_remove("RUST_PLUGINS_TOKEN")
        .env_remove("RUST_PLUGINS_ALLOW_NO_AUTH")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("set RUST_PLUGINS_TOKEN"));
}

struct RecordingProvider(std::sync::Arc<std::sync::Mutex<Vec<Recorded>>>);

#[derive(Clone, Debug)]
struct Recorded {
    prompt: String,
    memory: Vec<String>,
    ambient: Vec<String>,
    phased: bool,
}

impl Provider for RecordingProvider {
    fn complete(
        &self,
        prompt: String,
        _history: Vec<Turn>,
    ) -> BoxFuture<'_, Result<String, PluginError>> {
        Box::pin(async move { Ok(prompt) })
    }

    fn chat(
        &self,
        input: trss_rust_plugins::ai_chat::Completion,
    ) -> BoxFuture<'_, Result<String, PluginError>> {
        self.0.lock().unwrap().push(Recorded {
            prompt: input.prompt.clone(),
            memory: input.memories,
            ambient: input.ambient,
            phased: !input.plan.is_empty(),
        });
        Box::pin(async move {
            Ok(format!("AI：{} {}", input.prompt, input.hint)
                .trim()
                .to_owned())
        })
    }

    fn analyze<'a>(
        &'a self,
        input: &trss_rust_plugins::ai_chat::Completion,
        mode: trss_rust_plugins::ai_chat::Analysis,
    ) -> BoxFuture<'a, Result<Option<String>, PluginError>> {
        use trss_rust_plugins::ai_chat::Analysis;
        let value = match mode {
            Analysis::ShouldSpeak if input.prompt.contains("只在说笑") => "SPEAK: NO",
            Analysis::ShouldSpeak => "SPEAK: YES\nHINT: 先回答",
            Analysis::PlanReply => "列出要点",
        };
        Box::pin(async move { Ok(Some(value.to_owned())) })
    }
}

#[derive(Default)]
struct TestStore(std::sync::Mutex<std::collections::HashMap<trss_rust_plugins::Scope, Vec<Turn>>>);

impl trss_rust_plugins::TurnStore for TestStore {
    fn load(
        &self,
        scope: trss_rust_plugins::Scope,
        _command: &str,
        limit: usize,
    ) -> Result<Vec<Turn>, PluginError> {
        let state = self.0.lock().unwrap();
        let turns = state.get(&scope).map(Vec::as_slice).unwrap_or_default();
        Ok(turns[turns.len().saturating_sub(limit)..].to_vec())
    }

    fn append(
        &self,
        scope: trss_rust_plugins::Scope,
        _command: &str,
        turn: &Turn,
    ) -> Result<(), PluginError> {
        self.0
            .lock()
            .unwrap()
            .entry(scope)
            .or_default()
            .push(turn.clone());
        Ok(())
    }
}

impl trss_rust_plugins::ai_chat::MemorySource for TestStore {
    fn recall(
        &self,
        scope: trss_rust_plugins::Scope,
        sender: u64,
        _query: &str,
    ) -> Result<Vec<String>, PluginError> {
        use trss_rust_plugins::{Chat, Scope};
        Ok(
            if scope
                == (Scope {
                    bot: 9,
                    chat: Chat::Group(11),
                })
                && sender == 11
            {
                vec!["只属于群11的旧记忆".to_owned()]
            } else {
                Vec::new()
            },
        )
    }
}

#[tokio::test]
async fn imported_text_policy_gate_and_memory_isolation_across_onebot() {
    use std::{
        fs,
        sync::{Arc, Mutex},
    };
    use trss_rust_plugins::{Chat, Scope, ai_policy::Policy};

    let config = std::env::temp_dir().join(format!(
        "yunzai-native-text-policy-{}.yaml",
        std::process::id()
    ));
    fs::write(
        &config,
        r#"
personality:
  bot_name: "铃兰"
reasoning:
  talk_frequency: 1
  keyword_triggers: ['^必回:']
  ignore_patterns: ['^忽略']
quiet_hours:
  enabled: false
filter:
  black_users: ['15']
models:
  providers: [{enabled: true, base_url: 'https://disabled.invalid', api_key: 'ignored-fixture'}]
"#,
    )
    .unwrap();
    let policy = Policy::from_legacy_file(&config, true, [11].into(), 480).unwrap();
    fs::remove_file(&config).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/OneBotv11", listener.local_addr().unwrap());
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let store = Arc::new(TestStore::default());
    let mut host = Host::new(Some("fixture-only".to_owned()));
    host.restrict_to_bot(9);
    host.set_turn_store(store.clone());
    host.register(
        AiChat::new(RecordingProvider(recorded.clone()))
            .with_policy(policy)
            .with_memory(store.clone()),
    )
    .unwrap();
    let task = tokio::spawn(host.serve(listener));
    let mut ws = dial(&url, 9).await;
    send(&mut ws, event(9, 15, 90, Some(11), "#ai 黑名单不回")).await;
    send(&mut ws, event(9, 11, 91, Some(11), "忽略，不应该回复")).await;
    send(&mut ws, event(9, 11, 92, Some(11), "大家只在说笑")).await;
    no_reply(&mut ws).await;

    send(&mut ws, event(9, 11, 1, Some(11), "怎么回答这道题？")).await;
    let group = action(&mut ws).await;
    assert_eq!(text(&group), "怎么回答这道题？ 先回答");
    assert!(store.0.lock().unwrap().is_empty());
    acknowledge(&mut ws, &group, true).await;

    let mut mentioned = event(9, 11, 2, Some(12), "只在说笑");
    mentioned["message"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"type":"at","data":{"qq":"9"}}));
    send(&mut ws, mentioned).await;
    let mention = action(&mut ws).await;
    assert_eq!(text(&mention), "只在说笑");
    acknowledge(&mut ws, &mention, false).await;

    send(&mut ws, event(9, 11, 3, None, "私聊不要求@")).await;
    let private = action(&mut ws).await;
    assert_eq!(text(&private), "私聊不要求@");
    acknowledge(&mut ws, &private, false).await;

    send(&mut ws, event(9, 11, 4, Some(11), "#ai状态")).await;
    let admin = action(&mut ws).await;
    assert!(text(&admin).starts_with("Rust AI 聊天正在运行"));
    acknowledge(&mut ws, &admin, true).await;
    send(&mut ws, event(9, 12, 5, Some(11), "#ai状态")).await;
    no_reply(&mut ws).await;

    let rows = store.0.lock().unwrap();
    let messages = rows
        .get(&Scope {
            bot: 9,
            chat: Chat::Group(11),
        })
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].prompt, "怎么回答这道题？");
    let records = recorded.lock().unwrap();
    assert_eq!(records.len(), 3);
    assert!(records[0].phased);
    assert_eq!(records[0].memory, ["只属于群11的旧记忆"]);
    assert_eq!(records[0].ambient, ["11: 大家只在说笑"]);
    assert!(records[1..].iter().all(|record| record.ambient.is_empty()));
    assert_eq!(records[2].prompt, "私聊不要求@");
    assert!(records[1..].iter().all(|record| record.memory.is_empty()));
    task.abort();
}

struct FallbackFixture {
    empty: bool,
    trace: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    number: u8,
}

impl Provider for FallbackFixture {
    fn complete(
        &self,
        prompt: String,
        history: Vec<Turn>,
    ) -> BoxFuture<'_, Result<String, PluginError>> {
        self.trace.lock().unwrap().push(self.number);
        let empty = self.empty;
        Box::pin(async move {
            if empty {
                Ok(" ".to_owned())
            } else {
                Ok(format!("备用模型：{}；历史 {} 轮", prompt, history.len()))
            }
        })
    }
}

#[tokio::test]
async fn fallback_uses_next_provider_for_empty_primary_response() {
    use std::sync::{Arc, Mutex};
    use trss_rust_plugins::ai_chat::Fallback;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/OneBotv11", listener.local_addr().unwrap());
    let trace = Arc::new(Mutex::new(Vec::new()));
    let mut host = Host::new(Some("fixture-only".to_owned()));
    host.register(AiChat::new(Fallback(vec![
        FallbackFixture {
            empty: true,
            trace: trace.clone(),
            number: 1,
        },
        FallbackFixture {
            empty: false,
            trace: trace.clone(),
            number: 2,
        },
        FallbackFixture {
            empty: false,
            trace: trace.clone(),
            number: 3,
        },
    ])))
    .unwrap();
    let job = tokio::spawn(host.serve(listener));
    let mut ws = dial(&url, 9).await;
    send(&mut ws, event(9, 11, 1, None, "#ai 备用模型测试")).await;
    let response = action(&mut ws).await;
    assert_eq!(text(&response), "备用模型：备用模型测试；历史 0 轮");
    assert_eq!(*trace.lock().unwrap(), [1, 2]);
    job.abort();
}
