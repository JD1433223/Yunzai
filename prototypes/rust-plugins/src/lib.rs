use futures_util::{SinkExt, StreamExt, future::BoxFuture};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
    time::{Instant, interval, timeout},
};
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::{
        Message,
        handshake::server::{ErrorResponse, Request, Response},
        http::StatusCode,
        protocol::WebSocketConfig,
    },
};

const MAX_CONNECTIONS: usize = 32;
const MAX_IN_FLIGHT: usize = 32;
const MAX_PER_CONNECTION: usize = 16;
const MAX_SEEN: usize = 4096;
const MAX_CHATS: usize = 256;
const MAX_TURNS: usize = 6;
const MAX_AMBIENT: usize = 8;
const AMBIENT_LIFETIME: Duration = Duration::from_secs(1800);
const MAX_PROMPT: usize = 4096;
const MAX_ANSWER: usize = 4096;
const FRAME_LIMIT: usize = 64 * 1024;
const ACK_TIMEOUT: Duration = Duration::from_secs(10);
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Chat {
    Group(u64),
    Private(u64),
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Scope {
    pub bot: u64,
    pub chat: Chat,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Turn {
    pub prompt: String,
    pub answer: String,
}

pub struct Invocation {
    pub scope: Scope,
    pub sender: u64,
    pub prompt: String,
    pub sender_name: String,
    pub trigger: Trigger,
    pub history: Vec<Turn>,
    pub ambient: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trigger {
    Explicit,
    Mention,
    Keyword,
    Private,
    Passive,
    Summary,
    Review,
    Admin,
}

pub struct Incoming<'a> {
    pub scope: Scope,
    pub sender: u64,
    pub text: &'a str,
    pub mentioned: bool,
}

#[derive(Debug)]
pub struct PluginError;

pub trait TurnStore: Send + Sync {
    /// Return the most recent turns, in chronological order.
    fn load(&self, scope: Scope, command: &str, limit: usize) -> Result<Vec<Turn>, PluginError>;
    fn append(&self, scope: Scope, command: &str, turn: &Turn) -> Result<(), PluginError>;
}

/// In-process Rust plugins register one explicit command each. There is no
/// stable dynamic-library ABI and no execution of Node plugin code.
pub trait Plugin: Send + Sync {
    fn command(&self) -> &'static str;
    fn respond(&self, invocation: Invocation) -> BoxFuture<'_, Result<String, PluginError>>;
    fn select<'a>(&self, incoming: &Incoming<'a>) -> Option<(Trigger, &'a str)> {
        let (command, prompt) = incoming.text.trim().split_once(char::is_whitespace)?;
        (command == self.command()).then_some((Trigger::Explicit, prompt.trim()))
    }
    fn observe(&self, _incoming: &Incoming<'_>) -> bool {
        false
    }

    fn process(
        &self,
        invocation: Invocation,
    ) -> BoxFuture<'_, Result<Option<String>, PluginError>> {
        Box::pin(async move { self.respond(invocation).await.map(Some) })
    }
}

pub struct Host {
    plugins: HashMap<&'static str, Arc<dyn Plugin>>,
    turn_store: Option<Arc<dyn TurnStore>>,
    state: Arc<Mutex<State>>,
    echo: AtomicU64,
    token: Option<String>,
    plugin_timeout: Duration,
    allowed_chats: Option<HashSet<Chat>>,
    allowed_bot: Option<u64>,
}

impl Host {
    pub fn new(token: Option<String>) -> Self {
        Self {
            plugins: HashMap::new(),
            turn_store: None,
            state: Default::default(),
            echo: AtomicU64::new(0),
            token,
            plugin_timeout: Duration::from_secs(15),
            allowed_chats: None,
            allowed_bot: None,
        }
    }

    pub fn with_plugin_timeout(mut self, duration: Duration) -> Self {
        self.plugin_timeout = duration;
        self
    }

    pub fn set_turn_store(&mut self, store: Arc<dyn TurnStore>) {
        self.turn_store = Some(store);
    }

    pub fn restrict_to_bot(&mut self, bot: u64) {
        self.allowed_bot = Some(bot);
    }

    pub fn restrict_to(&mut self, chats: HashSet<Chat>) {
        self.allowed_chats = Some(chats);
    }

    pub fn register(&mut self, plugin: impl Plugin + 'static) -> io::Result<()> {
        let command = plugin.command();
        if !command.starts_with('#') || command.len() < 2 || command.contains(char::is_whitespace) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a #command",
            ));
        }
        if self.plugins.contains_key(command) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "duplicate plugin command",
            ));
        }
        self.plugins.insert(command, Arc::new(plugin));
        Ok(())
    }

    /// Serve one reverse WebSocket endpoint. The listener must be loopback.
    pub async fn serve(self, listener: TcpListener) -> io::Result<()> {
        if !listener.local_addr()?.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "loopback bind required",
            ));
        }
        let host = Arc::new(self);
        let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let mut active = JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (stream, peer) = accepted?;
                    if !peer.ip().is_loopback() { continue; }
                    let Ok(permit) = connections.clone().try_acquire_owned() else { continue };
                    let host = host.clone();
                    active.spawn(async move {
                        let _permit = permit;
                        host.connection(stream).await;
                    });
                }
                Some(_) = active.join_next(), if !active.is_empty() => {}
            }
        }
    }

    async fn connection(&self, stream: TcpStream) {
        let mut bot_id = None;
        let config = WebSocketConfig::default()
            .max_message_size(Some(FRAME_LIMIT))
            .max_frame_size(Some(FRAME_LIMIT));
        let Ok(Ok(mut socket)) = timeout(
            Duration::from_secs(5),
            accept_hdr_async_with_config(
                stream,
                |req: &Request, response: Response| {
                    if req.uri().path() != "/OneBotv11" {
                        return Err(rejection(StatusCode::NOT_FOUND));
                    }
                    if let Some(token) = &self.token {
                        let mut auth = req.headers().get_all("authorization").iter();
                        let supplied = auth
                            .next()
                            .and_then(|header| header.to_str().ok())
                            .and_then(|header| header.strip_prefix("Bearer "));
                        if auth.next().is_some()
                            || !supplied.is_some_and(|value| {
                                bool::from(value.as_bytes().ct_eq(token.as_bytes()))
                            })
                        {
                            return Err(rejection(StatusCode::UNAUTHORIZED));
                        }
                    }
                    let mut roles = req.headers().get_all("x-client-role").iter();
                    if roles
                        .next()
                        .is_some_and(|role| !role.as_bytes().eq_ignore_ascii_case(b"universal"))
                        || roles.next().is_some()
                    {
                        return Err(rejection(StatusCode::BAD_REQUEST));
                    }
                    let mut ids = req.headers().get_all("x-self-id").iter();
                    if let Some(value) = ids.next() {
                        bot_id = value.to_str().ok().and_then(parse_id);
                        if bot_id.is_none() || ids.next().is_some() {
                            return Err(rejection(StatusCode::BAD_REQUEST));
                        }
                    }
                    if let (Some(seen), Some(allowed)) = (bot_id, self.allowed_bot) {
                        if seen != allowed {
                            return Err(rejection(StatusCode::FORBIDDEN));
                        }
                    }
                    Ok(response)
                },
                Some(config),
            ),
        )
        .await
        else {
            return;
        };

        let mut jobs = JoinSet::new();
        let mut pending = HashMap::<String, Pending>::new();
        let mut tick = interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                frame = socket.next() => {
                    let Some(Ok(frame)) = frame else { break };
                    let text = match frame {
                        Message::Text(text) => text,
                        Message::Close(_) => {
                            let _ = timeout(SEND_TIMEOUT, socket.flush()).await;
                            break;
                        }
                        Message::Ping(_) => {
                            if !matches!(timeout(SEND_TIMEOUT, socket.flush()).await, Ok(Ok(()))) { break; }
                            continue;
                        }
                        _ => continue,
                    };
                    let Ok(data) = serde_json::from_str::<Value>(&text) else { continue };
                    if let Some(echo) = data["echo"].as_str() {
                        if let Some(reply) = pending.remove(echo) {
                            if reply.deadline > Instant::now() && data["status"] == "ok" && data["retcode"].as_i64() == Some(0) {
                                if let Some(turn) = reply.turn {
                                    reply.lease.record(turn.clone());
                                    if let Some(store) = self.turn_store.clone() {
                                        let (scope, command) = reply.lease.key;
                                        if !matches!(tokio::task::spawn_blocking(move || store.append(scope, command, &turn)).await, Ok(Ok(()))) {
                                            eprintln!("native plugin: could not persist acknowledged turn");
                                        }
                                    }
                                }
                            } else {
                                eprintln!("native plugin: send_msg was not acknowledged successfully");
                            }
                        }
                        continue;
                    }
                    if data["post_type"] == "meta_event" && data["meta_event_type"] == "lifecycle"
                        && data["sub_type"] == "connect" && bot_id.is_none()
                    {
                        bot_id = id(&data["self_id"]);
                    }
                    if jobs.len() + pending.len() >= MAX_PER_CONNECTION { continue; }
                    let Some(event) = Event::parse(&data) else { continue };
                    if bot_id.is_some_and(|id| id != event.scope.bot) ||
                        self.allowed_bot.is_some_and(|id| id != event.scope.bot) { continue; }
                    bot_id = Some(event.scope.bot);
                    if self.allowed_chats.as_ref().is_some_and(|chats| !chats.contains(&event.scope.chat)) { continue; }
                    let incoming = Incoming {
                        scope: event.scope, sender: event.sender, text: &event.text, mentioned: event.mentioned,
                    };
                    let explicit = incoming.text.split_whitespace().next().and_then(|cmd| self.plugins.get(cmd));
                    let selected = if let Some(plugin) = explicit {
                        plugin.select(&incoming).map(|selection| (plugin, selection))
                    } else {
                        // A passive route may coexist with other plugins, without producing two replies.
                        self.plugins.values().filter_map(|plugin| plugin.select(&incoming)
                            .map(|selection| (plugin, selection))).min_by_key(|(plugin, _)| plugin.command())
                    };
                    let ambient = if let Some((plugin, _)) = selected {
                        self.state.lock().unwrap().ambient((event.scope, plugin.command()))
                    } else { Vec::new() };
                    for plugin in self.plugins.values() {
                        if plugin.observe(&incoming) {
                            let text = format!("{}: {}", event.sender_name, event.text.trim());
                            self.state.lock().unwrap().observe((event.scope, plugin.command()), event.id, truncate(text, 1500));
                        }
                    }
                    let Some((plugin, (trigger, prompt))) = selected else { continue };
                    if prompt.is_empty() || prompt.len() > MAX_PROMPT { continue; }
                    let command = plugin.command();
                    let Some((lease, history)) = Lease::start(&self.state, event.scope, command, event.id) else { continue };
                    let mut invocation = Invocation {
                        scope: event.scope, sender: event.sender, sender_name: event.sender_name,
                        prompt: prompt.to_owned(), history, trigger, ambient,
                    };
                    let plugin = plugin.clone();
                    let store = self.turn_store.clone();
                    let deadline = self.plugin_timeout;
                    jobs.spawn(async move {
                        let prompt = invocation.prompt.clone();
                        let result = timeout(deadline, async {
                            if let Some(store) = store {
                                let scope = invocation.scope;
                                if let Ok(Ok(history)) = tokio::task::spawn_blocking(move || store.load(scope, command, MAX_TURNS)).await {
                                    let offset = history.len().saturating_sub(MAX_TURNS);
                                    invocation.history = history.into_iter().skip(offset).map(|turn| Turn {
                                        prompt: truncate(turn.prompt, MAX_PROMPT), answer: truncate(turn.answer, MAX_ANSWER),
                                    }).collect();
                                }
                            }
                            plugin.process(invocation).await
                        }).await;
                        let visible_failure = !matches!(trigger, Trigger::Passive);
                        let (answer, turn) = match result {
                            Ok(Ok(Some(output))) if !output.trim().is_empty() => {
                                let answer = truncate(output, MAX_ANSWER);
                                let turn = (trigger != Trigger::Admin).then(|| Turn { prompt, answer: answer.clone() });
                                (Some(answer), turn)
                            }
                            Ok(Ok(_)) => (None, None),
                            Err(_) if visible_failure => (Some("AI 响应超时，请稍后再试。".to_owned()), None),
                            _ if visible_failure => (Some("AI 暂时无法回复，请稍后再试。".to_owned()), None),
                            _ => (None, None),
                        };
                        (lease, answer, turn)
                    });
                }
                Some(Ok((lease, answer, turn))) = jobs.join_next(), if !jobs.is_empty() => {
                    let Some(answer) = answer else { continue };
                    let echo = format!("rust-{}", self.echo.fetch_add(1, Ordering::Relaxed));
                    let mut params = json!({ "message": [{"type": "text", "data": {"text": answer}}] });
                    match lease.key.0.chat {
                        Chat::Group(id) => { params["message_type"] = json!("group"); params["group_id"] = json!(id); }
                        Chat::Private(id) => { params["message_type"] = json!("private"); params["user_id"] = json!(id); }
                    }
                    let request = json!({"action": "send_msg", "params": params, "echo": echo});
                    if !matches!(timeout(SEND_TIMEOUT, socket.send(Message::Text(request.to_string().into()))).await, Ok(Ok(()))) { break; }
                    pending.insert(echo, Pending { lease, turn, deadline: Instant::now() + ACK_TIMEOUT });
                }
                _ = tick.tick() => {
                    let now = Instant::now();
                    pending.retain(|_, reply| {
                        if reply.deadline > now { true } else {
                            eprintln!("native plugin: timed out waiting for send_msg receipt");
                            false
                        }
                    });
                }
            }
        }
    }
}

fn rejection(status: StatusCode) -> ErrorResponse {
    let mut response = ErrorResponse::new(None);
    *response.status_mut() = status;
    response
}

fn truncate(mut input: String, max: usize) -> String {
    if input.len() > max {
        let mut end = max;
        while !input.is_char_boundary(end) {
            end -= 1;
        }
        input.truncate(end);
    }
    input
}

fn parse_id(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    text.parse::<u64>().ok().filter(|&number| number != 0)
}

fn id(data: &Value) -> Option<u64> {
    data.as_u64()
        .filter(|&number| number != 0)
        .or_else(|| data.as_str().and_then(parse_id))
}

struct Event {
    scope: Scope,
    sender: u64,
    id: i64,
    text: String,
    sender_name: String,
    mentioned: bool,
}

impl Event {
    fn parse(data: &Value) -> Option<Self> {
        if data["post_type"] != "message" {
            return None;
        }
        let bot = id(&data["self_id"])?;
        let sender = id(&data["user_id"])?;
        if bot == sender {
            return None;
        }
        let chat = match data["message_type"].as_str()? {
            "group" => Chat::Group(id(&data["group_id"])?),
            // Never send sessions originating from temporary group chats to a friend conversation.
            "private" if data["sub_type"].is_null() || data["sub_type"] == "friend" => {
                Chat::Private(sender)
            }
            _ => return None,
        };
        let message = &data["message"];
        let mut mentioned = false;
        let text = match message.as_str() {
            Some(text) if !text.contains("[CQ:") => text.to_owned(),
            Some(_) => return None,
            None => {
                let mut text = String::new();
                for segment in message.as_array()? {
                    match segment["type"].as_str() {
                        Some("text") => text.push_str(segment["data"]["text"].as_str()?),
                        Some("at") if id(&segment["data"]["qq"]) == Some(bot) => mentioned = true,
                        _ => return None,
                    }
                }
                text
            }
        };
        let sender_data = &data["sender"];
        let sender_name = sender_data["card"]
            .as_str()
            .filter(|name| !name.trim().is_empty())
            .or_else(|| sender_data["nickname"].as_str())
            .map(|name| truncate(name.to_owned(), 80))
            .unwrap_or_else(|| sender.to_string());
        let id = data["message_id"]
            .as_i64()
            .or_else(|| data["message_id"].as_str()?.parse().ok())?;
        Some(Self {
            scope: Scope { bot, chat },
            sender,
            id,
            text,
            sender_name,
            mentioned,
        })
    }
}

type Conversation = (Scope, &'static str);
type SeenMessage = (Scope, i64);

#[derive(Default)]
struct State {
    history: HashMap<Conversation, VecDeque<Turn>>,
    chats: VecDeque<Conversation>,
    busy: HashSet<Conversation>,
    seen: HashSet<SeenMessage>,
    seen_order: VecDeque<SeenMessage>,
    ambient: HashMap<Conversation, VecDeque<Observed>>,
    ambient_order: VecDeque<Conversation>,
}

struct Observed {
    id: i64,
    seen: Instant,
    text: String,
}

impl State {
    fn ambient(&self, scope: Conversation) -> Vec<String> {
        self.ambient
            .get(&scope)
            .into_iter()
            .flatten()
            .filter(|item| item.seen.elapsed() < AMBIENT_LIFETIME)
            .map(|item| item.text.clone())
            .collect()
    }

    fn observe(&mut self, scope: Conversation, id: i64, text: String) {
        if let Some(index) = self.ambient_order.iter().position(|key| *key == scope) {
            self.ambient_order.remove(index);
        } else if self.ambient_order.len() == MAX_CHATS {
            let oldest = self.ambient_order.pop_front().unwrap();
            self.ambient.remove(&oldest);
        }
        self.ambient_order.push_back(scope);
        let recent = self.ambient.entry(scope).or_default();
        if recent.iter().any(|item| item.id == id) {
            return;
        }
        if recent.len() == MAX_AMBIENT {
            recent.pop_front();
        }
        recent.push_back(Observed {
            id,
            seen: Instant::now(),
            text,
        });
    }
}

struct Lease {
    state: Arc<Mutex<State>>,
    key: Conversation,
}

impl Lease {
    fn start(
        state: &Arc<Mutex<State>>,
        scope: Scope,
        command: &'static str,
        id: i64,
    ) -> Option<(Self, Vec<Turn>)> {
        let mut data = state.lock().unwrap();
        let key = (scope, command);
        let message = (scope, id);
        if data.seen.contains(&message)
            || data.busy.len() >= MAX_IN_FLIGHT
            || !data.busy.insert(key)
        {
            return None;
        }
        if data.seen_order.len() == MAX_SEEN {
            let oldest = data.seen_order.pop_front().unwrap();
            data.seen.remove(&oldest);
        }
        data.seen.insert(message);
        data.seen_order.push_back(message);
        let history = data
            .history
            .get(&key)
            .map(|turns| turns.iter().cloned().collect())
            .unwrap_or_default();
        Some((
            Self {
                state: state.clone(),
                key,
            },
            history,
        ))
    }

    fn record(&self, turn: Turn) {
        let mut data = self.state.lock().unwrap();
        if let Some(index) = data.chats.iter().position(|key| *key == self.key) {
            data.chats.remove(index);
        } else if data.chats.len() == MAX_CHATS {
            let oldest = data.chats.pop_front().unwrap();
            data.history.remove(&oldest);
        }
        data.chats.push_back(self.key);
        let turns = data.history.entry(self.key).or_default();
        if turns.len() == MAX_TURNS {
            turns.pop_front();
        }
        turns.push_back(turn);
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.state.lock().unwrap().busy.remove(&self.key);
    }
}

struct Pending {
    lease: Lease,
    turn: Option<Turn>,
    deadline: Instant,
}

pub mod ai_chat;
pub mod ai_policy;
mod knowledge;
pub mod legacy;
pub mod snapshot;
