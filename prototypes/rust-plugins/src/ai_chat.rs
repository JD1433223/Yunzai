use crate::{Invocation, Plugin, PluginError, Turn};
use futures_util::future::BoxFuture;

/// The provider sees only this plugin's context for one conversation.
pub trait Provider: Send + Sync {
    fn complete(
        &self,
        prompt: String,
        history: Vec<Turn>,
    ) -> BoxFuture<'_, Result<String, PluginError>>;
}

pub struct AiChat<P>(pub P);

impl<P: Provider> Plugin for AiChat<P> {
    fn command(&self) -> &'static str {
        "#ai"
    }

    fn respond(&self, invocation: Invocation) -> BoxFuture<'_, Result<String, PluginError>> {
        self.0.complete(invocation.prompt, invocation.history)
    }
}

pub struct Fake;

impl Provider for Fake {
    fn complete(
        &self,
        prompt: String,
        history: Vec<Turn>,
    ) -> BoxFuture<'_, Result<String, PluginError>> {
        Box::pin(async move { Ok(format!("[离线演示，历史 {} 轮] {prompt}", history.len())) })
    }
}

#[cfg(feature = "openai")]
pub struct OpenAi {
    client: reqwest::Client,
    endpoint: reqwest::Url,
    model: String,
    key: String,
}

#[cfg(feature = "openai")]
impl OpenAi {
    /// Require HTTPS, and do not forward the authorization header to redirects.
    pub fn new(endpoint: &str, model: String, key: String) -> Result<Self, PluginError> {
        let endpoint = reqwest::Url::parse(endpoint).map_err(|_| PluginError)?;
        if endpoint.scheme() != "https"
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || model.trim().is_empty()
            || key.trim().is_empty()
        {
            return Err(PluginError);
        }
        let client = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(std::time::Duration::from_secs(5))
            .build()
            .map_err(|_| PluginError)?;
        Ok(Self {
            client,
            endpoint,
            model,
            key,
        })
    }
}

#[cfg(feature = "openai")]
impl Provider for OpenAi {
    fn complete(
        &self,
        prompt: String,
        history: Vec<Turn>,
    ) -> BoxFuture<'_, Result<String, PluginError>> {
        use serde_json::{Value, json};
        Box::pin(async move {
            let mut messages = Vec::with_capacity(history.len() * 2 + 1);
            for turn in history {
                messages.push(json!({"role":"user", "content":turn.prompt}));
                messages.push(json!({"role":"assistant", "content":turn.answer}));
            }
            messages.push(json!({"role":"user", "content":prompt}));
            let mut response = self.client.post(self.endpoint.clone())
                .bearer_auth(&self.key)
                .json(&json!({"model": self.model, "messages": messages, "max_tokens": 512, "stream": false}))
                .send().await.map_err(|_| PluginError)?
                .error_for_status().map_err(|_| PluginError)?;
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(|_| PluginError)? {
                if body.len() + chunk.len() > 256 * 1024 {
                    return Err(PluginError);
                }
                body.extend_from_slice(&chunk);
            }
            let response: Value = serde_json::from_slice(&body).map_err(|_| PluginError)?;
            response["choices"][0]["message"]["content"]
                .as_str()
                .map(str::to_owned)
                .ok_or(PluginError)
        })
    }
}
