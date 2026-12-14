use std::{collections::HashSet, env, io, net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use trss_rust_plugins::{
    Chat, Host,
    ai_chat::{AiChat, Fake, Provider},
    ai_policy::Policy,
    legacy::LegacyStore,
};

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn read_chats() -> io::Result<Option<HashSet<Chat>>> {
    let mut present = false;
    let mut chats = HashSet::new();
    for (key, destination) in [
        ("RUST_AI_ALLOW_GROUPS", Chat::Group as fn(u64) -> Chat),
        ("RUST_AI_ALLOW_USERS", Chat::Private as fn(u64) -> Chat),
    ] {
        let list = match env::var(key) {
            Ok(value) => value,
            Err(env::VarError::NotPresent) => continue,
            Err(_) => return Err(invalid(key)),
        };
        present = true;
        if list.trim().is_empty() {
            continue;
        }
        for item in list.split(',') {
            let text = item.trim();
            let id = text
                .parse::<u64>()
                .ok()
                .filter(|&value| value != 0 && text.bytes().all(|byte| byte.is_ascii_digit()))
                .ok_or_else(|| invalid(key))?;
            chats.insert(destination(id));
        }
    }
    Ok(present.then_some(chats))
}

fn read_policy() -> io::Result<Policy> {
    let engaged = match env::var("RUST_AI_ENGAGEMENT").as_deref() {
        Ok("legacy") => true,
        Ok("explicit") | Err(env::VarError::NotPresent) => false,
        _ => return Err(invalid("RUST_AI_ENGAGEMENT must be explicit or legacy")),
    };
    let admins = match env::var("RUST_AI_ADMINS") {
        Ok(value) if !value.trim().is_empty() => value
            .split(',')
            .map(|id| {
                id.trim()
                    .parse::<u64>()
                    .ok()
                    .filter(|&id| id != 0)
                    .ok_or_else(|| invalid("invalid RUST_AI_ADMINS"))
            })
            .collect::<io::Result<_>>()?,
        Ok(_) | Err(env::VarError::NotPresent) => HashSet::new(),
        Err(_) => return Err(invalid("invalid RUST_AI_ADMINS")),
    };
    let offset = match env::var("RUST_AI_UTC_OFFSET_MINUTES") {
        Ok(value) => value
            .parse::<i64>()
            .ok()
            .filter(|value| (-720..=840).contains(value))
            .ok_or_else(|| invalid("invalid RUST_AI_UTC_OFFSET_MINUTES"))?,
        Err(env::VarError::NotPresent) => 480,
        Err(_) => return Err(invalid("invalid RUST_AI_UTC_OFFSET_MINUTES")),
    };
    if let Some(path) = env::var_os("RUST_AI_LEGACY_CONFIG") {
        Policy::from_legacy_file(Path::new(&path), engaged, admins, offset)
    } else if let Some(path) = env::var_os("RUST_AI_LEGACY_SNAPSHOT") {
        Policy::from_snapshot(Path::new(&path), engaged, admins, offset)
    } else {
        Ok(Policy::default_with(engaged, admins, offset))
    }
}

fn register_chat(
    host: &mut Host,
    provider: impl Provider + 'static,
    policy: Policy,
    legacy: Option<Arc<LegacyStore>>,
) -> io::Result<()> {
    let mut chat = AiChat::new(provider).with_policy(policy);
    if let Some(store) = legacy {
        chat = chat.with_memory(store);
    }
    host.register(chat)
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let bind: SocketAddr = env::var("RUST_PLUGINS_BIND")
        .unwrap_or_else(|_| "127.0.0.1:5802".into())
        .parse()
        .map_err(|_| invalid("invalid RUST_PLUGINS_BIND"))?;
    if !bind.ip().is_loopback() {
        return Err(invalid("RUST_PLUGINS_BIND must be loopback"));
    }
    let token = match env::var("RUST_PLUGINS_TOKEN") {
        Ok(token) if token.bytes().all(|ch| ch.is_ascii_graphic()) && !token.is_empty() => {
            Some(token)
        }
        Err(env::VarError::NotPresent)
            if env::var("RUST_PLUGINS_ALLOW_NO_AUTH").as_deref() == Ok("1") =>
        {
            None
        }
        _ => {
            return Err(invalid(
                "set RUST_PLUGINS_TOKEN (or explicitly RUST_PLUGINS_ALLOW_NO_AUTH=1 for local fixtures)",
            ));
        }
    };
    let authenticated = token.is_some();
    let plugin_timeout = match env::var("RUST_AI_TIMEOUT_SECS") {
        Ok(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| (1..=120).contains(value))
            .ok_or_else(|| invalid("RUST_AI_TIMEOUT_SECS must be 1..=120"))?,
        Err(env::VarError::NotPresent) => 15,
        Err(_) => return Err(invalid("invalid RUST_AI_TIMEOUT_SECS")),
    };
    let mut host = Host::new(token).with_plugin_timeout(Duration::from_secs(plugin_timeout));
    let allowed = read_chats()?;
    let has_allowed = allowed.as_ref().is_some_and(|chats| !chats.is_empty());
    if let Some(chats) = allowed {
        host.restrict_to(chats);
    }
    if env::var_os("RUST_AI_LEGACY_SNAPSHOT").is_some() && (!authenticated || !has_allowed) {
        return Err(invalid(
            "a legacy snapshot requires RUST_PLUGINS_TOKEN and an explicit group/user allowlist",
        ));
    }
    let legacy = LegacyStore::from_env()?.map(Arc::new);
    if let Some(store) = legacy.clone() {
        host.restrict_to_bot(store.bot());
        host.set_turn_store(store);
    }
    let policy = read_policy()?;
    match env::var("RUST_AI_PROVIDER").as_deref() {
        Ok("fake") | Err(env::VarError::NotPresent) => {
            register_chat(&mut host, Fake, policy, legacy)?
        }
        Ok("openai") => {
            if !authenticated {
                return Err(invalid("openai requires RUST_PLUGINS_TOKEN"));
            }
            if !has_allowed {
                return Err(invalid(
                    "openai requires RUST_AI_ALLOW_GROUPS or RUST_AI_ALLOW_USERS",
                ));
            }
            #[cfg(feature = "openai")]
            {
                let required = |key: &'static str| env::var(key).map_err(|_| invalid(key));
                let provider = trss_rust_plugins::ai_chat::OpenAi::new(
                    &required("RUST_AI_OPENAI_ENDPOINT")?,
                    required("RUST_AI_OPENAI_MODEL")?,
                    required("RUST_AI_OPENAI_KEY")?,
                )
                .map_err(|_| invalid("invalid OpenAI-compatible provider settings"))?;
                let mut providers = vec![provider];
                match env::var("RUST_AI_OPENAI_FALLBACKS") {
                    Ok(json) => {
                        if json.len() > 8192 {
                            return Err(invalid("RUST_AI_OPENAI_FALLBACKS is too large"));
                        }
                        let list: Vec<serde_json::Value> = serde_json::from_str(&json)
                            .map_err(|_| invalid("invalid RUST_AI_OPENAI_FALLBACKS"))?;
                        if list.len() > 2 {
                            return Err(invalid("at most 2 fallback providers are supported"));
                        }
                        for value in list {
                            let field = |name: &'static str| {
                                value[name].as_str().ok_or_else(|| {
                                    invalid("fallback must have endpoint, model and key")
                                })
                            };
                            let alternate = trss_rust_plugins::ai_chat::OpenAi::new(
                                field("endpoint")?,
                                field("model")?.to_owned(),
                                field("key")?.to_owned(),
                            )
                            .map_err(|_| invalid("invalid fallback provider settings"))?;
                            providers.push(alternate);
                        }
                    }
                    Err(env::VarError::NotPresent) => {}
                    Err(_) => return Err(invalid("invalid RUST_AI_OPENAI_FALLBACKS")),
                }
                register_chat(
                    &mut host,
                    trss_rust_plugins::ai_chat::Fallback(providers),
                    policy,
                    legacy,
                )?;
            }
            #[cfg(not(feature = "openai"))]
            return Err(invalid(
                "rebuild with --features openai to enable this provider",
            ));
        }
        _ => return Err(invalid("RUST_AI_PROVIDER must be fake or openai")),
    }
    let listener = TcpListener::bind(bind).await?;
    eprintln!(
        "native Rust plugins listening at ws://{}/OneBotv11",
        listener.local_addr()?
    );
    host.serve(listener).await
}
