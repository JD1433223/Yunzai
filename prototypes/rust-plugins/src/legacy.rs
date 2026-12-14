//! Read legacy memories without changing the imported database. Rust writes its
//! own acknowledged turns in a separate database so rollback remains possible.
use crate::{
    Chat, PluginError, Scope, Turn, TurnStore,
    ai_chat::MemorySource,
    knowledge::Knowledge,
    snapshot::{MARKER, invalid},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::Value;
use std::{
    collections::HashSet,
    env, fs, io,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const MAX_TURNS: usize = 30;
const MAX_NOTES: usize = 9;
const MAX_NOTE: usize = 480;
const MAX_QUERY: usize = 160;
const MAX_TERMS: usize = 24;
const STOP: &[&str] = &[
    "你们", "我们", "他们", "什么", "怎么", "如何", "哪个", "哪些", "记得", "喜欢", "之前", "上次",
    "时候", "这个", "那个", "请问", "知道", "可以", "还是", "现在", "一下",
];

pub struct LegacyStore {
    root: PathBuf,
    bot: u64,
    memory: Option<Mutex<Connection>>,
    turns: Mutex<Connection>,
    policy: Retrieval,
    knowledge: Option<Knowledge>,
}

struct Retrieval {
    enabled: bool,
    profile: bool,
    results: usize,
    summaries: usize,
    session_timeout_ms: i64,
    consolidate: bool,
    note_ttl: Option<i64>,
    knowledge_enabled: bool,
    knowledge_threshold: f32,
    knowledge_max: usize,
}

impl Retrieval {
    fn read(root: &Path) -> io::Result<Self> {
        let load = |rel: &str| -> io::Result<serde_yaml::Value> {
            let path = root.join(rel);
            match fs::symlink_metadata(&path) {
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(serde_yaml::Value::Null),
                Err(err) => Err(err),
                Ok(meta) if meta.is_file() && meta.len() <= 1024 * 1024 => {
                    serde_yaml::from_slice(&fs::read(path)?)
                        .map_err(|_| invalid("invalid AI Chat YAML in snapshot"))
                }
                Ok(_) => Err(invalid("AI Chat YAML is not a small regular file")),
            }
        };
        let defaults = load("config/default_config/ai-chat.yaml")?;
        let custom = load("config/config/ai-chat.yaml")?;
        let memory = |key: &str| {
            custom["memory"][key]
                .as_bool()
                .or_else(|| defaults["memory"][key].as_bool())
        };
        let flag = |key: &str| {
            custom["memory"]["retrieval"][key]
                .as_bool()
                .or_else(|| defaults["memory"]["retrieval"][key].as_bool())
        };
        let number = |key: &str| {
            custom["memory"]["retrieval"][key]
                .as_u64()
                .or_else(|| defaults["memory"]["retrieval"][key].as_u64())
        };
        let k = |key: &str| {
            if custom["knowledge"][key].is_null() {
                &defaults["knowledge"][key]
            } else {
                &custom["knowledge"][key]
            }
        };
        let attr = |section: &str, key: &str| {
            custom["memory"][section]
                .as_mapping()
                .and_then(|map| map.get(key))
                .unwrap_or(&defaults["memory"][section][key])
        };
        let explicit_ttl = custom["memory"]["long_term"]
            .as_mapping()
            .is_some_and(|map| map.contains_key("default_ttl_days"))
            || defaults["memory"]["long_term"]
                .as_mapping()
                .is_some_and(|map| map.contains_key("default_ttl_days"));
        let ttl = attr("long_term", "default_ttl_days");
        Ok(Self {
            session_timeout_ms: custom["session"]["timeout"]
                .as_u64()
                .or_else(|| defaults["session"]["timeout"].as_u64())
                .unwrap_or(1800)
                .clamp(60, 86_400) as i64
                * 1000,
            consolidate: attr("consolidation", "enabled").as_bool().unwrap_or(true),
            note_ttl: if explicit_ttl && ttl.is_null() {
                None
            } else {
                Some(ttl.as_u64().unwrap_or(90).clamp(1, 3650) as i64 * 86_400_000)
            },
            knowledge_enabled: k("enabled").as_bool().unwrap_or(true),
            knowledge_threshold: k("similarity_threshold")
                .as_f64()
                .unwrap_or(0.6)
                .clamp(0.05, 1.0) as f32,
            knowledge_max: k("max_chunks").as_u64().unwrap_or(3).clamp(1, 3) as usize,
            enabled: memory("enabled").unwrap_or(true),
            profile: flag("include_user_profile").unwrap_or(true),
            results: number("max_results").unwrap_or(5).clamp(1, 6) as usize,
            summaries: if flag("include_summaries").unwrap_or(true) {
                number("max_summaries").unwrap_or(3).clamp(1, 3) as usize
            } else {
                0
            },
        })
    }
}

impl LegacyStore {
    pub fn from_env() -> io::Result<Option<Self>> {
        env::var_os("RUST_AI_LEGACY_SNAPSHOT")
            .map(|root| {
                Self::open_with_knowledge(
                    Path::new(&root),
                    env::var("RUST_AI_LEGACY_KNOWLEDGE").as_deref() == Ok("1"),
                )
            })
            .transpose()
    }

    pub fn open(root: &Path) -> io::Result<Self> {
        Self::open_with_knowledge(root, false)
    }

    pub fn open_with_knowledge(root: &Path, enable: bool) -> io::Result<Self> {
        let metadata = fs::symlink_metadata(root.join(MARKER))?;
        if !metadata.is_file() || metadata.len() > 256 {
            return Err(invalid("invalid snapshot marker"));
        }
        let marker: Value = serde_json::from_slice(&fs::read(root.join(MARKER))?)
            .map_err(|_| invalid("invalid snapshot marker"))?;
        let bot = marker["bot"]
            .as_str()
            .and_then(|id| id.parse::<u64>().ok())
            .filter(|id| *id != 0)
            .ok_or_else(|| invalid("snapshot has no valid bot binding"))?;
        if marker["version"].as_u64() != Some(1) {
            return Err(invalid("unsupported snapshot version"));
        }

        let policy = Retrieval::read(root)?;
        let knowledge = if enable && policy.knowledge_enabled {
            Some(Knowledge::load(
                &root.join("config/knowledge.json"),
                policy.knowledge_threshold,
                policy.knowledge_max,
            )?)
        } else {
            None
        };
        let memory_path = root.join("config/memory.db");
        let memory = match fs::symlink_metadata(&memory_path) {
            Ok(meta) if meta.is_file() => {
                let db = Connection::open_with_flags(
                    &memory_path,
                    OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
                )
                .map_err(io::Error::other)?;
                db.execute_batch("PRAGMA trusted_schema = OFF; PRAGMA query_only = ON;")
                    .map_err(io::Error::other)?;
                db.busy_timeout(Duration::from_millis(500))
                    .map_err(io::Error::other)?;
                // Version without FTS5 is supported, but a copy of the wrong
                // database must not silently behave as a blank memory.
                db.prepare("SELECT scope,content,keywords,importance,last_accessed,expires_at,metadata FROM memory_entries LIMIT 0")
                    .map_err(io::Error::other)?;
                Some(Mutex::new(db))
            }
            Ok(_) => return Err(invalid("memory.db is not a regular file")),
            Err(err) if err.kind() == io::ErrorKind::NotFound && marker["memory"] != true => None,
            Err(err) => return Err(err),
        };
        let turn_path = root.join("rust-turns.db");
        match fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&turn_path)
        {
            Ok(_) => {}
            Err(e)
                if e.kind() == io::ErrorKind::AlreadyExists
                    && fs::symlink_metadata(&turn_path)?.is_file() => {}
            Err(e) => return Err(e),
        };
        let turns = Connection::open_with_flags(
            &turn_path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(io::Error::other)?;
        turns
            .busy_timeout(Duration::from_millis(500))
            .map_err(io::Error::other)?;
        turns.execute_batch(
            "PRAGMA trusted_schema = OFF;
             CREATE TABLE IF NOT EXISTS native_binding(
                id INTEGER PRIMARY KEY CHECK(id=1), bot TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS native_turns(
                id INTEGER PRIMARY KEY,
                bot TEXT NOT NULL, scope TEXT NOT NULL, command TEXT NOT NULL,
                prompt TEXT NOT NULL, answer TEXT NOT NULL, created_at INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS native_turn_scope ON native_turns(bot, scope, command, id);
             CREATE TABLE IF NOT EXISTS memory_entries(
                id INTEGER PRIMARY KEY, scope TEXT NOT NULL, content TEXT NOT NULL, keywords TEXT NOT NULL DEFAULT '',
                importance REAL NOT NULL DEFAULT 1, last_accessed INTEGER NOT NULL, expires_at INTEGER,
                metadata TEXT NOT NULL DEFAULT '{}', UNIQUE(scope,content)
             );
             CREATE TABLE IF NOT EXISTS native_sessions(
                scope TEXT PRIMARY KEY, last_seen INTEGER NOT NULL, count INTEGER NOT NULL,
                first_line TEXT NOT NULL, last_line TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS native_summaries(
                id INTEGER PRIMARY KEY, scope TEXT NOT NULL, created_at INTEGER NOT NULL, summary TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS native_summary_scope ON native_summaries(scope,id);"
        ).map_err(io::Error::other)?;

        turns
            .execute(
                "INSERT OR IGNORE INTO native_binding(id,bot) VALUES (1,?1)",
                [bot.to_string()],
            )
            .map_err(io::Error::other)?;
        let binding: String = turns
            .query_row("SELECT bot FROM native_binding WHERE id=1", [], |r| {
                r.get(0)
            })
            .map_err(io::Error::other)?;
        if binding != bot.to_string() {
            return Err(invalid("Rust data was created for a different bot"));
        }

        Ok(Self {
            root: root.to_owned(),
            bot,
            memory,
            turns: Mutex::new(turns),
            policy,
            knowledge,
        })
    }

    pub fn bot(&self) -> u64 {
        self.bot
    }

    fn read_notes(&self, scope: Scope, sender: u64, query: &str) -> rusqlite::Result<Vec<String>> {
        if scope.bot != self.bot || matches!(scope.chat, Chat::Private(id) if id != sender) {
            return Ok(vec![]);
        }
        let key = scope_key(scope);
        let mut notes = Vec::with_capacity(MAX_NOTES);
        let mut seen = HashSet::new();
        let mut push = |note: String| {
            let capped: String = note.trim().chars().take(MAX_NOTE).collect();
            if !capped.is_empty() && notes.len() < MAX_NOTES && seen.insert(capped.clone()) {
                notes.push(capped);
            }
        };
        let mut count = 0;
        let mut hits = HashSet::new();
        let now = now_ms();
        if self.policy.enabled {
            let native = self
                .turns
                .lock()
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            for note in search(&native, &key, query, self.policy.results, now)? {
                if hits.insert(note.clone()) {
                    push(note);
                    count += 1;
                }
            }
        }
        let db = self
            .memory
            .as_ref()
            .filter(|_| self.policy.enabled)
            .map(|conn| conn.lock().map_err(|_| rusqlite::Error::InvalidQuery))
            .transpose()?;
        if let Some(db) = db.as_ref() {
            for scope in [&key[..], "global"] {
                if count >= self.policy.results {
                    break;
                }
                for note in search(db, scope, query, self.policy.results - count, now)? {
                    if hits.insert(note.clone()) {
                        push(note);
                        count += 1;
                    }
                }
            }
            if self.policy.summaries > 0 && table_exists(db, "conversation_summaries")? {
                let mut stmt = db.prepare_cached(
                    "SELECT substr(summary,1,480) FROM conversation_summaries
                     WHERE scope=?1 AND summary IS NOT NULL AND summary<>'' ORDER BY created_at DESC,id DESC LIMIT ?2",
                )?;
                for row in stmt.query_map(params![key, self.policy.summaries as i64], |r| {
                    r.get::<_, String>(0)
                })? {
                    push(format!("历史摘要：{}", row?));
                }
            }
        }
        // The legacy DB stores no bot ID. Binding the copy to one bot prevents
        // using it as a fallback for a different account in the same host.
        if self.policy.enabled
            && self.policy.profile
            && matches!(scope.chat, Chat::Private(id) if id == sender)
        {
            let profile = self
                .root
                .join("config/profiles")
                .join(format!("{sender}.md"));
            let on_disk = fs::symlink_metadata(&profile)
                .ok()
                .filter(|m| m.is_file() && m.len() <= 64 * 1024)
                .and_then(|_| fs::read_to_string(&profile).ok());
            if let Some(profile) = on_disk {
                push(format!("用户画像：{profile}"));
            } else if let Some(db) = db.as_ref() {
                if table_exists(db, "user_profiles")? {
                    let record: Option<(String, i64)> = db.query_row(
                        "SELECT substr(coalesce(nickname,''),1,120),coalesce(message_count,0) FROM user_profiles WHERE user_id=?1",
                        [&key], |r| Ok((r.get(0)?, r.get(1)?)),
                    ).optional()?;
                    if let Some((nick, count)) = record {
                        push(format!("用户画像：昵称 {nick}，交互次数 {count}"));
                    }
                }
            }
        }
        drop(db);
        if self.policy.enabled && self.policy.consolidate && self.policy.summaries > 0 {
            let native = self
                .turns
                .lock()
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            let summary: Option<String> = native
                .query_row(
                    "SELECT summary FROM native_summaries WHERE scope=?1 ORDER BY id DESC LIMIT 1",
                    [&key],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(summary) = summary {
                notes.push(
                    format!("近期会话摘录：{summary}")
                        .chars()
                        .take(MAX_NOTE)
                        .collect(),
                );
            }
        }
        if let Some(knowledge) = &self.knowledge {
            for note in knowledge.notes(query) {
                if notes.len() >= MAX_NOTES + 2 {
                    break;
                }
                notes.push(note.chars().take(MAX_NOTE).collect());
            }
        }
        Ok(notes)
    }
}

impl MemorySource for LegacyStore {
    fn recall(&self, scope: Scope, sender: u64, query: &str) -> Result<Vec<String>, PluginError> {
        self.read_notes(scope, sender, query)
            .map_err(|_| PluginError)
    }
}

impl TurnStore for LegacyStore {
    fn load(&self, scope: Scope, command: &str, limit: usize) -> Result<Vec<Turn>, PluginError> {
        if scope.bot != self.bot {
            return Ok(vec![]);
        }
        let db = self.turns.lock().map_err(|_| PluginError)?;
        let mut stmt = db
            .prepare_cached(
                "SELECT prompt,answer FROM (SELECT id,prompt,answer FROM native_turns
              WHERE bot=?1 AND scope=?2 AND command=?3 ORDER BY id DESC LIMIT ?4) ORDER BY id",
            )
            .map_err(|_| PluginError)?;
        stmt.query_map(
            params![
                self.bot.to_string(),
                scope_key(scope),
                command,
                limit.min(MAX_TURNS) as i64
            ],
            |r| {
                Ok(Turn {
                    prompt: r.get(0)?,
                    answer: r.get(1)?,
                })
            },
        )
        .map_err(|_| PluginError)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| PluginError)
    }

    fn append(&self, scope: Scope, command: &str, turn: &Turn) -> Result<(), PluginError> {
        if scope.bot != self.bot {
            return Err(PluginError);
        }
        let mut db = self.turns.lock().map_err(|_| PluginError)?;
        let tx = db.transaction().map_err(|_| PluginError)?;
        let key = scope_key(scope);
        let bot = self.bot.to_string();
        let now = now_ms();
        if self.policy.enabled && command == "#ai" {
            self.continue_memory(&tx, &key, turn, now)
                .map_err(|_| PluginError)?;
        }
        tx.execute(
            "INSERT INTO native_turns(bot,scope,command,prompt,answer,created_at) VALUES (?1,?2,?3,?4,?5,?6)",
            params![bot, key, command, turn.prompt, turn.answer, now],
        ).map_err(|_| PluginError)?;
        tx.execute(
            "DELETE FROM native_turns WHERE bot=?1 AND scope=?2 AND command=?3 AND id <
             (SELECT id FROM native_turns WHERE bot=?1 AND scope=?2 AND command=?3 ORDER BY id DESC LIMIT 1 OFFSET ?4)",
            params![bot, key, command, (MAX_TURNS - 1) as i64],
        ).map_err(|_| PluginError)?;
        tx.commit().map_err(|_| PluginError)
    }
}

impl LegacyStore {
    fn continue_memory(
        &self,
        tx: &rusqlite::Transaction<'_>,
        key: &str,
        turn: &Turn,
        now: i64,
    ) -> rusqlite::Result<()> {
        if let Some(note) = turn
            .prompt
            .trim()
            .strip_prefix("记住：")
            .or_else(|| turn.prompt.trim().strip_prefix("记住:"))
        {
            let trimmed = note.trim().chars().take(360).collect::<String>();
            if !trimmed.is_empty() {
                let expiration = self.policy.note_ttl.map(|ttl| now.saturating_add(ttl));
                tx.execute("INSERT INTO memory_entries(scope,content,last_accessed,expires_at)
                             VALUES (?1,?2,?3,?4)
                             ON CONFLICT(scope,content) DO UPDATE
                             SET last_accessed=excluded.last_accessed,expires_at=excluded.expires_at",
                             params![key,trimmed,now,expiration])?;
                tx.execute("DELETE FROM memory_entries WHERE scope=?1 AND (expires_at <= ?2 OR id IN
                    (SELECT id FROM memory_entries WHERE scope=?1 ORDER BY last_accessed DESC,id DESC LIMIT -1 OFFSET 500))",
                    params![key,now])?;
            }
        }
        if !self.policy.consolidate {
            return Ok(());
        }
        let line: String = turn.prompt.trim().chars().take(120).collect();
        let session: Option<(i64, i64, String, String)> = tx
            .query_row(
                "SELECT last_seen,count,first_line,last_line FROM native_sessions WHERE scope=?1",
                [key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let (first, count) = if let Some((last_seen, count, first, last)) = session {
            if now.saturating_sub(last_seen) >= self.policy.session_timeout_ms {
                // Deterministic first/last excerpt; never pretend it is an LLM summary.
                let excerpt = if count == 1 {
                    format!("1 轮：{first}")
                } else {
                    format!("{count} 轮。开头：{first}；末尾：{last}")
                };
                tx.execute(
                    "INSERT INTO native_summaries(scope,created_at,summary) VALUES (?1,?2,?3)",
                    params![key, last_seen, excerpt],
                )?;
                tx.execute("DELETE FROM native_summaries WHERE scope=?1 AND id IN
                     (SELECT id FROM native_summaries WHERE scope=?1 ORDER BY id DESC LIMIT -1 OFFSET 30)", [key])?;
                (line.clone(), 1)
            } else {
                (first, count.saturating_add(1))
            }
        } else {
            (line.clone(), 1)
        };
        tx.execute("INSERT INTO native_sessions(scope,last_seen,count,first_line,last_line) VALUES (?1,?2,?3,?4,?5)
                    ON CONFLICT(scope) DO UPDATE SET last_seen=excluded.last_seen,count=excluded.count,
                        first_line=excluded.first_line,last_line=excluded.last_line",params![key,now,count,first,line])?;
        Ok(())
    }
}

fn scope_key(scope: Scope) -> String {
    match scope.chat {
        Chat::Group(id) => format!("group_{id}"),
        Chat::Private(id) => format!("user_{id}"),
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn table_exists(db: &Connection, name: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name=?1 AND type='table')",
        [name],
        |r| r.get(0),
    )
}

fn search(
    db: &Connection,
    scope: &str,
    query: &str,
    limit: usize,
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let query: String = query
        .chars()
        .take(MAX_QUERY)
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();
    if query.is_empty() || limit == 0 {
        return Ok(vec![]);
    }
    const VISIBLE: &str = "
        me.scope = ?1 AND (me.expires_at IS NULL OR me.expires_at > ?2)
        AND (?1 <> 'global' OR CASE WHEN json_valid(me.metadata) THEN
            json_extract(me.metadata,'$.source')='admin' AND json_extract(me.metadata,'$.visibility')='public' ELSE 0 END)";
    if table_exists(db, "memory_fts")? {
        let sql = format!("SELECT substr(me.content,1,480) FROM memory_entries me JOIN memory_fts fts ON fts.rowid=me.id
            WHERE {VISIBLE} AND memory_fts MATCH ?3
            ORDER BY fts.rank * me.importance / (1.0 + max(0,?2-me.last_accessed)/86400000.0), me.id DESC LIMIT ?4");
        let fts = (|| {
            let mut stmt = db.prepare_cached(&sql)?;
            stmt.query_map(
                params![scope, now, format!("\"{query}\""), limit as i64],
                |row| row.get(0),
            )?
            .collect::<rusqlite::Result<Vec<String>>>()
        })();
        if let Ok(rows) = fts {
            if !rows.is_empty() {
                return Ok(rows);
            }
        }
    }

    // Fallback uses scoped lexical ranking and Han pairs. SQL text is fixed;
    // neither questions nor scope values enter SQL syntax.
    let mut words = vec![(&query[..], 8)];
    let mut pairs = Vec::new();
    for word in query.split_whitespace() {
        if word.len() >= 2 && !STOP.contains(&word) && word != query {
            words.push((word, 3));
        }
        for pair in word.chars().collect::<Vec<_>>().windows(2) {
            let han = |c| matches!(c, '\u{3400}'..='\u{9fff}' | '\u{20000}'..='\u{323af}');
            if pair.iter().all(|c| han(*c)) {
                pairs.push(pair.iter().collect::<String>());
            }
        }
    }
    let mut used = words.iter().map(|(word, _)| *word).collect::<HashSet<_>>();
    for pair in &pairs {
        if !STOP.contains(&pair.as_str()) && used.insert(pair) {
            words.push((pair, 1));
        }
    }
    words.truncate(MAX_TERMS);
    let terms = serde_json::to_string(&words).map_err(|_| rusqlite::Error::InvalidQuery)?;
    let sql = format!(
        "SELECT substr(me.content,1,480),
         (SELECT SUM(json_extract(t.value,'$[1]') *
            (2 * (instr(lower(coalesce(me.keywords,'')),json_extract(t.value,'$[0]')) > 0)
              + (instr(lower(me.content),json_extract(t.value,'$[0]')) > 0)))
          FROM json_each(?3) t) AS score
         FROM memory_entries me WHERE {VISIBLE} AND score > 0
         ORDER BY score DESC,me.importance DESC,me.last_accessed DESC,me.id DESC LIMIT ?4"
    );
    let mut stmt = db.prepare_cached(&sql)?;
    stmt.query_map(params![scope, now, terms, limit as i64], |row| row.get(0))?
        .collect()
}
