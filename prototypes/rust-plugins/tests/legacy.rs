use rusqlite::{Connection, params};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use trss_rust_plugins::{
    Chat, Scope, Turn, TurnStore, ai_chat::MemorySource, legacy::LegacyStore, snapshot,
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("legacy-ai-test-{}-{stamp}", std::process::id()));
        fs::create_dir(&root).unwrap();
        Self(root)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn seed(root: &Path) -> Connection {
    fs::create_dir_all(root.join("config/profiles")).unwrap();
    fs::create_dir_all(root.join("config/config")).unwrap();
    fs::write(
        root.join("config/config/ai-chat.yaml"),
        "memory: {enabled: true}\n",
    )
    .unwrap();
    fs::write(
        root.join("config/profiles/10.md"),
        "# 画像\n只允许私聊读到我的偏好",
    )
    .unwrap();
    fs::write(
        root.join("config/scheduler-tasks.json"),
        r#"[{"id":"example","enabled":true}]"#,
    )
    .unwrap();
    let db = Connection::open(root.join("config/memory.db")).unwrap();
    db.execute_batch("
        PRAGMA journal_mode=WAL;
        CREATE TABLE memory_entries (id INTEGER PRIMARY KEY,scope,content,keywords,importance,last_accessed,expires_at,metadata);
        CREATE TABLE user_profiles (user_id,nickname,message_count);
        CREATE TABLE conversation_summaries (id INTEGER PRIMARY KEY,scope,summary,created_at);
        CREATE TABLE memory_session_drafts (id INTEGER PRIMARY KEY,scope,recent);
        CREATE VIRTUAL TABLE memory_fts USING fts5(content,keywords,content=memory_entries,content_rowid=id);
        CREATE TRIGGER fts_insert AFTER INSERT ON memory_entries BEGIN
          INSERT INTO memory_fts(rowid,content,keywords) VALUES(new.id,new.content,new.keywords); END;
        INSERT INTO conversation_summaries(scope,summary,created_at) VALUES
          ('user_10','只属于 10 的摘要',1), ('group_11','只属于 11 群的摘要',2);
        INSERT INTO user_profiles VALUES ('user_10','仅作回退的昵称',7);
        INSERT INTO memory_session_drafts(scope,recent) VALUES ('group_11','未结束草稿');
    ").unwrap();
    for (scope, content, expires, metadata) in [
        ("user_10", "我爱喝无糖乌龙茶", None, "{}"),
        ("group_10", "10 群喜欢有糖乌龙茶", None, "{}"),
        ("group_11", "11 群偏好焙火乌龙茶", None, "{}"),
        (
            "global",
            "公开乌龙茶公告",
            None,
            r#"{"source":"admin","visibility":"public"}"#,
        ),
        (
            "global",
            "不公开的乌龙茶备注",
            None,
            r#"{"source":"admin","visibility":"private"}"#,
        ),
        (
            "global",
            "来源不允许的乌龙茶",
            None,
            r#"{"source":"anything","visibility":"public"}"#,
        ),
        ("global", "破损条目乌龙茶", None, "{broken"),
        ("user_10", "过期乌龙茶", Some(1i64), "{}"),
        ("user_10", "exact phrase", None, "{}"),
    ] {
        db.execute("INSERT INTO memory_entries(scope,content,keywords,importance,last_accessed,expires_at,metadata)
                    VALUES (?1,?2,?2,1,1,?3,?4)", params![scope,content,expires,metadata]).unwrap();
    }
    db
}

#[test]
fn copies_committed_wal_preserving_database_and_old_state() {
    let t = Temp::new();
    let old = t.0.join("node");
    let state = t.0.join("rust");
    let source = seed(&old);
    let src_image = Connection::open(old.join("config/image-cache.db")).unwrap();
    src_image.execute_batch("CREATE TABLE image_cache (url,tag); INSERT INTO image_cache VALUES ('fixture','caption');").unwrap();
    assert!(old.join("config/memory.db-wal").exists());
    let report = snapshot::take(&old, &state, 500, None, None).unwrap();
    assert_eq!((report.databases, report.files), (2, 3));
    assert_eq!(
        fs::metadata(&state).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(state.join("config/config/ai-chat.yaml"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        fs::read(state.join("config/scheduler-tasks.json")).unwrap(),
        fs::read(old.join("config/scheduler-tasks.json")).unwrap()
    );
    assert!(!state.join("config/memory.db-wal").exists());
    assert!(snapshot::take(&old, &state, 500, None, None).is_err());
    assert_eq!(
        source
            .query_row("SELECT COUNT(*) FROM memory_entries", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        9
    );
    let db = Connection::open(state.join("config/memory.db")).unwrap();
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM memory_entries", [], |r| r
            .get::<_, u32>(0))
            .unwrap(),
        9
    );
    assert_eq!(
        db.query_row("SELECT recent FROM memory_session_drafts", [], |r| r
            .get::<_, String>(0))
            .unwrap(),
        "未结束草稿"
    );
    assert_eq!(
        db.query_row(
            r#"SELECT COUNT(*) FROM memory_fts WHERE memory_fts MATCH '"exact phrase"'"#,
            [],
            |r| r.get::<_, u32>(0)
        )
        .unwrap(),
        1
    );
}

#[test]
fn scoped_recall_profile_fallback_and_restart_safe_turns() {
    let t = Temp::new();
    let old = t.0.join("node");
    let state = t.0.join("rust");
    let _source = seed(&old);
    snapshot::take(&old, &state, 500, None, None).unwrap();
    let store = LegacyStore::open(&state).unwrap();
    let dm = Scope {
        bot: 500,
        chat: Chat::Private(10),
    };
    let group_same_id = Scope {
        bot: 500,
        chat: Chat::Group(10),
    };
    let group_other = Scope {
        bot: 500,
        chat: Chat::Group(11),
    };
    let other_bot = Scope {
        bot: 501,
        chat: Chat::Private(10),
    };
    let recall = |scope| {
        store
            .recall(scope, 10, "上次聊过哪些乌龙茶？")
            .unwrap()
            .join("\n")
    };
    let my = recall(dm);
    for expected in [
        "我爱喝无糖乌龙茶",
        "公开乌龙茶公告",
        "只属于 10 的摘要",
        "只允许私聊读到我的偏好",
    ] {
        assert!(my.contains(expected), "{my}");
    }
    for absent in ["不公开", "来源不允许", "破损条目", "10 群", "11 群", "过期"] {
        assert!(!my.contains(absent), "{my}");
    }
    assert!(recall(group_same_id).contains("10 群喜欢"));
    assert!(!recall(group_same_id).contains("只允许私聊"));
    assert!(!recall(group_same_id).contains("我爱喝无糖"));
    assert!(recall(group_other).contains("只属于 11 群的摘要"));
    assert!(recall(other_bot).is_empty());
    assert!(
        store
            .recall(dm, 10, "exact phrase")
            .unwrap()
            .contains(&"exact phrase".into())
    );
    for i in 0..35 {
        store
            .append(
                dm,
                "#ai",
                &Turn {
                    prompt: format!("prompt {i}"),
                    answer: format!("answer {i}"),
                },
            )
            .unwrap();
    }
    drop(store);
    let store = LegacyStore::open(&state).unwrap();
    let turns = store.load(dm, "#ai", 40).unwrap();
    assert_eq!(turns.len(), 30);
    assert_eq!(turns[0].prompt, "prompt 5");
    assert_eq!(turns[29].answer, "answer 34");
    for scope in [group_same_id, group_other, other_bot] {
        assert!(store.load(scope, "#ai", 6).unwrap().is_empty());
    }
    assert!(!old.join("rust-turns.db").exists());
}

#[test]
fn rejects_linked_and_corrupt_state_without_ready_marker() {
    let t = Temp::new();
    let old = t.0.join("node");
    let state = t.0.join("rust");
    fs::create_dir_all(old.join("config/profiles")).unwrap();
    fs::write(t.0.join("not-plugin-data"), "not imported").unwrap();
    let link = old.join("config/profiles/42.md");
    std::os::unix::fs::symlink(t.0.join("not-plugin-data"), &link).unwrap();
    assert!(snapshot::take(&old, &state, 700, None, None).is_err());
    assert!(!state.exists());
    fs::remove_file(link).unwrap();
    fs::write(old.join("config/memory.db"), b"not SQLite").unwrap();
    assert!(snapshot::take(&old, &state, 700, None, None).is_err());
    assert!(!state.exists());
    assert!(LegacyStore::open(&state).is_err());
}

#[test]
fn native_scoped_notes_and_ended_session_excerpts_do_not_change_old_memory() {
    let t = Temp::new();
    let old = t.0.join("node");
    let state = t.0.join("rust");
    let source = seed(&old);
    snapshot::take(&old, &state, 500, None, None).unwrap();
    let store = LegacyStore::open(&state).unwrap();
    let dm = Scope {
        bot: 500,
        chat: Chat::Private(10),
    };
    let same_id_group = Scope {
        bot: 500,
        chat: Chat::Group(10),
    };
    store
        .append(
            dm,
            "#ai",
            &Turn {
                prompt: "记住：平常早餐点豆浆油条".into(),
                answer: "知道了".into(),
            },
        )
        .unwrap();
    store
        .append(
            dm,
            "#ai",
            &Turn {
                prompt: "再加一个烧饼".into(),
                answer: "好的".into(),
            },
        )
        .unwrap();
    let db = Connection::open(state.join("rust-turns.db")).unwrap();
    db.execute("UPDATE native_sessions SET last_seen=1", [])
        .unwrap();
    store
        .append(
            dm,
            "#ai",
            &Turn {
                prompt: "新会话开始".into(),
                answer: "你好".into(),
            },
        )
        .unwrap();
    let own = store.recall(dm, 10, "早餐点什么豆浆？").unwrap().join("\n");
    assert!(own.contains("平常早餐点豆浆油条"), "{own}");
    assert!(
        own.contains("2 轮。开头：记住：平常早餐点豆浆油条；末尾：再加一个烧饼"),
        "{own}"
    );
    assert!(
        !store
            .recall(same_id_group, 10, "早餐点什么豆浆？")
            .unwrap()
            .join("\n")
            .contains("豆浆油条")
    );
    assert_eq!(
        source
            .query_row("SELECT COUNT(*) FROM memory_entries", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        9
    );
}

#[test]
fn knowledge_is_opt_in_and_knowledge_notes_use_legacy_vectors() {
    let t = Temp::new();
    let old = t.0.join("node");
    let state = t.0.join("rust");
    let _source = seed(&old);
    let mut embedding = vec![0.0; 256];
    // Actual JS normalizes the query to lowercase before hashing.
    embedding[(97usize * 31 + 7) % 256] = 1.0;
    fs::write(old.join("config/knowledge.json"), serde_json::json!({"documents":[{"id":"one"}],"chunks":[
        {"docId":"one","content":"知识库合成记录","metadata":{"title":"合成文档"},"embedding":embedding}
    ]}).to_string()).unwrap();
    snapshot::take(&old, &state, 500, None, None).unwrap();
    let scope = Scope {
        bot: 500,
        chat: Chat::Group(10),
    };
    let plain = LegacyStore::open(&state).unwrap();
    assert!(
        !plain
            .recall(scope, 10, "A")
            .unwrap()
            .iter()
            .any(|n| n.contains("知识库"))
    );
    let reader = LegacyStore::open_with_knowledge(&state, true).unwrap();
    assert!(
        reader
            .recall(scope, 10, "A")
            .unwrap()
            .iter()
            .any(|n| n.contains("知识库合成记录"))
    );
}

#[test]
fn twenty_chinese_paraphrases_rank_scoped_memory_in_top_three() {
    // Same synthetic use cases as the legacy memory-review test.
    let fixture = [
        ("小林", "茉莉花茶", "还记得小林喜欢喝什么茶吗"),
        ("绘本", "周五归还", "借的绘本啥时候还"),
        ("纸桥", "限重三公斤", "纸桥能承受多重"),
        ("合唱", "练习地点东厅", "合唱在哪排练"),
        ("芦笛", "装在蓝盒", "芦笛收哪儿了"),
        ("兰花", "周三浇水", "兰花该哪天浇"),
        ("围棋", "红队先手", "围棋谁先走"),
        ("冰箱", "下层放草莓", "冰箱里草莓在哪一层"),
        ("雨衣", "挂在前门", "雨衣放到哪去了"),
        ("帆船", "五月开航", "帆船什么时候出发"),
        ("灯塔", "约在北入口", "灯塔集合是哪个门"),
        ("烘焙", "要带量杯", "烘焙课需要带啥"),
        ("木偶", "叫阿蓝", "木偶取了什么名字"),
        ("露营", "借两顶帐篷", "露营借几顶帐篷"),
        ("长笛", "演出排第二", "长笛节目排第几"),
        ("展览", "入场用纸票", "展览怎么入场"),
        ("菜园", "春天种豌豆", "菜园春天要种什么"),
        ("沙盘", "底座用软木", "沙盘底下垫什么"),
        ("排球", "在西场练习", "排球训练在哪"),
        ("拼图", "总共八百片", "拼图一共有多少块"),
    ];
    let t = Temp::new();
    let old = t.0.join("node");
    let state = t.0.join("rust");
    let source = seed(&old);
    for (term, detail, _) in fixture {
        for (scope, value) in [("group_100", detail), ("group_200", "隔群阴性样本")] {
            source.execute("INSERT INTO memory_entries(scope,content,keywords,importance,last_accessed,metadata)
                             VALUES (?1,?2,?3,1,1,'{}')",params![scope,format!("{term}：{value}"),term]).unwrap();
        }
    }
    snapshot::take(&old, &state, 500, None, None).unwrap();
    let store = LegacyStore::open(&state).unwrap();
    let chat = Scope {
        bot: 500,
        chat: Chat::Group(100),
    };
    for (term, detail, query) in fixture {
        let notes = store.recall(chat, 10, query).unwrap();
        assert!(
            notes
                .iter()
                .take(3)
                .any(|n| n == &format!("{term}：{detail}")),
            "{query}: {notes:?}"
        );
        assert!(
            !notes.iter().any(|n| n.contains("隔群阴性样本")),
            "{query}: {notes:?}"
        );
    }
}
