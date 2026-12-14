# TRSS-Yunzai 原生 Rust AI Chat（迁移预览）

**这还不是完整移植，也不是生产版的替代品。** Rust 原生通道和 Node.js 兼容通道仍相互独立。旧 Node 插件、配置和数据不需要改动。Rust 直接使用 OneBot v11 Universal 反向 WebSocket，也可以经独立 Rust 消息入口转发。不要把同一 Bot、同一消息同时交给两边，否则可能重复回复。

对照基线：TRSS-Yunzai `32a71230ad1ad88ab951404a58095f03084fb9af`；旧 AI Chat Node `c260be3d7544ec89304bab75f2e9bc03ee67df2d`。

## 1. 从旧版制作私有快照

在正常的测试/备份环境先停旧插件的写入或使用一致的备份，尤其是 JSON/Markdown 文件。SQLite 用 Backup API 读取已提交事务，自动包含未 checkpoint 的 WAL；不会直接复制裸数据库文件，也不会执行旧库迁移脚本。非 SQLite 文件不可能与数据库跨文件原子保存，因此不能边运行边做正式切换。目标目录的上一级应已存在，目标目录必须不存在且位于旧插件目录外。

从 TRSS-Yunzai 仓库根目录执行：

```bash
cargo build --locked --release --all-features --manifest-path prototypes/rust-plugins/Cargo.toml
prototypes/rust-plugins/target/release/migrate-ai-chat \
  /path/to/yunzai/plugins/ai-chat-plugin /private/path/ai-chat-rust-data YOUR_BOT_QQ_ID
```

已有自定义路径时，可额外传 `--billing-file PATH` 和 `--voice-file PATH` 将这两个文件保存在 `custom-state/`。迁移器不跟随源内的符号链接、不读取自定义 YAML 指向的任意路径；不会覆盖已有目录。成功时只报文件和数据库数量。快照目录 0700、复制的文件 0600。目录里可能包括密钥、用户画像和聊天内容，**不要上传或提交**。分开的旧目录不受影响。不要直接把旧插件目录设为 Rust 数据目录。

| 旧数据 | Rust 中的行为 |
|---|---|
| SQLite `memory_entries`（含 FTS5）、用户画像、已保存摘要；`profiles/*.md` | 按原 `user_ID` / `group_ID` 读取；先 FTS，再用中文相邻字和关键词兜底。旧全局记忆只允许管理员显式标记公开的条目。用户画像只给对应私聊。 |
| SQLite `memory_session_drafts` | 连同源库保留，等待将旧草稿合并流程移植；不会当作旧对话逐条重放。 |
| `knowledge.json` | 默认只归档。显式启用 `RUST_AI_LEGACY_KNOWLEDGE=1` 后，Rust 直接检索旧 256 维向量；旧知识库没有逐群权限，启用前请确认它可供所选白名单群和私聊使用。 |
| YAML | 保留原档。从快照合并默认和用户配置，再加载已实现的文本规则；不会自动使用旧 API 密钥、模型地址或跨群/跨用户共享开关。快照中的配置也用于记忆检索开关。 |
| 计费、定时任务和已有发送回执、每日总结、心流、自评、话题状态、图片数据库、头像、表情和音色 | 按原路径带走，供后续移植或回退。当前 Rust 不恢复这些功能运行，也不会执行已保存的定时任务。 |
| Redis 的 `ai-chat:health` / `ai-chat:traces` | 不跟随文件快照。需要时可在原机器用 `node prototypes/export-ai-chat-redis.mjs /private/path/ai-chat-rust-data` 单独导出；在环境里设置本机旧 Redis URL `AI_CHAT_LEGACY_REDIS_URL`（仅本机网络）。只读事务保存原值及过期时间；目前只归档，不接管 Redis 或恢复旧健康冷却。 |
| 当时 Node 内存里尚未落盘的短期聊天、缓冲等 | 停机后无法从现存文件恢复。已写到 SQLite/JSON 的部分不在此列。 |

## 2. 先离线试跑 Rust

```bash
export RUST_PLUGINS_TOKEN="$(openssl rand -hex 32)"
export RUST_AI_LEGACY_SNAPSHOT=/private/path/ai-chat-rust-data
export RUST_AI_ALLOW_USERS=YOUR_TEST_QQ_ID
# 如需测试群：export RUST_AI_ALLOW_GROUPS=YOUR_TEST_GROUP_ID
prototypes/rust-plugins/target/release/trss-rust-plugins
```

默认地址 `ws://127.0.0.1:5802/OneBotv11`；只允许绑定 loopback。协议端设置 `Authorization: Bearer <RUST_PLUGINS_TOKEN>`（有 `X-Client-Role` 时应为 `Universal`）。快照要求认证和非空白名单，并绑定导入时指定的唯一 Bot ID。群白名单表示该群成员可以触发，并不等于成员级授权。示例中使用假模型，无网络调用；发 `#ai 你还记得……吗？` 时只回显参考条数，不展示记忆内容。只有收到 OneBot 成功回执的对话才会进入单独的 `rust-turns.db`，重启可以接续。用 `#ai 记住：内容` 可以新增该私聊/群聊的长期条目，默认保留 90 天，可沿用旧版 TTL 设置；当前不做自动 LLM 抽取。新会话开始时可留前一个结束会话的首尾摘录，不伪装成模型摘要。

若仅测试手动聊天，保持默认 `RUST_AI_ENGAGEMENT=explicit`。要试验旧版文本策略，设 `RUST_AI_ENGAGEMENT=legacy`，开启受过滤的私聊、@、关键词和群聊回复判断。群普通文本只取最近少量作临时上下文，不会落盘。主人命令需显式设 `RUST_AI_ADMINS`。静默时段默认按 UTC+8 计算，可用 `RUST_AI_UTC_OFFSET_MINUTES` 调整。部分 JS 正则特性（例如向后断言）在 Rust 不受支持；加载不兼容规则会直接报错，不会悄悄跳过过滤。

## 3. 可选真实模型

编译时启用 `openai` 后，需显式配置 `RUST_AI_PROVIDER=openai`、`RUST_AI_OPENAI_ENDPOINT`（完整、可信的 HTTPS Chat Completions URL）、`RUST_AI_OPENAI_MODEL`、`RUST_AI_OPENAI_KEY`。可用 `RUST_AI_OPENAI_FALLBACKS` 配置最多两个备用端点（JSON 数组，元素字段 `endpoint`、`model`、`key`）。主请求失败或空回时按顺序回退，不对规划/判断单独做回退。不跟随重定向。**每个配置的服务都可能收到当前会话及相关旧记忆**；只使用你批准的服务，凭据通过私有环境注入。失败或超时的请求仍可能被服务商计费。本版没有旧账本接管和配额管理。

## 4. 切换与未覆盖的部分

可以继续并行运行两个通道，但让同一测试账号一次只连接一套。回退时关闭 Rust、恢复协议端到原 Node；不把 `rust-turns.db` 覆盖回旧库。新旧数据不自动双向同步。

当前原生覆盖文本对话、部分旧配置触发/推理、多个模型的顺序回退、旧记忆/画像/摘要与可选旧知识库、新消息恢复和少量管理命令。仍由 Node 版负责完整工具与群管理、多媒体（识图/生图/视频/TTS）、心流/关怀/定时发送、Puppeteer 总结/报表、自动记忆抽取和画像生成、完整命令集。本次没有连接或改动生产机器人，也没有真人群或付费接口验证。

```bash
cargo test --locked --all-features --manifest-path prototypes/rust-plugins/Cargo.toml
cargo clippy --locked --all-features --all-targets --manifest-path prototypes/rust-plugins/Cargo.toml -- -D warnings
# 先构建 debug 二进制；需要 TRSS 的 ws 依赖和旧 checkout 的 Sequelize/sqlite3。
node prototypes/test-ai-chat-legacy.mjs /path/to/legacy-ai-chat-plugin
node prototypes/test-ai-chat-redis-export.mjs
```
