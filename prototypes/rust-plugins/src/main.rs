use std::{collections::HashSet, env, io, net::SocketAddr};
use tokio::net::TcpListener;
use trss_rust_plugins::{
    Chat, Host,
    ai_chat::{AiChat, Fake},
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
    let mut host = Host::new(token);
    let allowed = read_chats()?;
    let has_allowed = allowed.as_ref().is_some_and(|chats| !chats.is_empty());
    if let Some(chats) = allowed {
        host.restrict_to(chats);
    }
    match env::var("RUST_AI_PROVIDER").as_deref() {
        Ok("fake") | Err(env::VarError::NotPresent) => host.register(AiChat(Fake))?,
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
                host.register(AiChat(provider))?;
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
