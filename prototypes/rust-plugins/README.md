# TRSS-Yunzai: Rust 原生插件实验

这套进程不加载 Node.js 插件，也不替换现有 Yunzai。旧插件仍由原 Node.js 进程处理；Rust 进程通过 `Plugin` trait 注册独立插件，`AiChat` 是第一个。新增 Rust 插件时实现 `Plugin` 并调用 `Host::register`；目前是编译时注册，没有动态库 ABI 或第三方插件沙箱。

## 本地试跑

从仓库根目录运行。下面的 secret 只是配置占位值，实际测试请使用自己的随机值。

```bash
RUST_PLUGINS_TOKEN='replace-with-a-random-token' \
  cargo run --locked --release --manifest-path prototypes/rust-plugins/Cargo.toml
```

监听 `ws://127.0.0.1:5802/OneBotv11`，只允许绑定 loopback。协议端用一条反向 WebSocket 同时收发事件和 API；如果提供 `X-Client-Role`，应为 `Universal`。鉴权头为 `Authorization: Bearer <RUST_PLUGINS_TOKEN>`。如果经 Rust 消息入口转发，将其上游改为这里，并显式配置 `INGRESS_UPSTREAM_AUTH="Bearer $RUST_PLUGINS_TOKEN"`；入口外侧用独立 token。一个入口实例只选一个上游，不复制事件。两套进程可以同时运行，但建议用另一个测试 Bot 或独立协议配置，不要把同一账号的同一消息同时接给两套插件，避免两边各回一次。

发 `#ai 你好`，离线模式会回显文本和当前有效历史轮数，不联网、不扣费。普通聊天、混合媒体、Bot 自己的消息和临时群私聊不触发。正式好友私聊按 Bot + 私聊用户隔离，群聊按 Bot + 群隔离（同群成员共享群上下文）。有 `X-Self-ID` 时按它固定连接身份；否则取第一个连接生命周期事件或有效消息中的 Bot ID。

## 可选真实模型

默认构建只有离线演示。显式用 `--features openai` 构建，并设置：

- `RUST_AI_PROVIDER=openai`。
- `RUST_AI_OPENAI_ENDPOINT`：可信服务的**完整 HTTPS** Chat Completions URL，例如 `https://api.openai.com/v1/chat/completions`。不跟随重定向。
- `RUST_AI_OPENAI_MODEL`、`RUST_AI_OPENAI_KEY`：模型 ID 和密钥，从运行环境注入，不进仓库。
- `RUST_AI_ALLOW_GROUPS`、`RUST_AI_ALLOW_USERS`：逗号分隔的群、私聊用户 ID。真实模式必须至少填一项，并且必须使用 `RUST_PLUGINS_TOKEN`；配置其一后，未列出的群和私聊均不响应。此限制也可用于离线模式。

真实模式会把当前提示和该会话内已收到成功回执的最多 6 轮历史发给所配置服务。群白名单包含该群所有成员的 `#ai`，不是用户白名单，可能产生费用；尚未实现配额和调用计费。只在你同意转发数据的会话测试。没有用真实账号、真实 QQ 或付费服务验证此原型。

## 边界与验证

- 每个插件会话最多 1 个未完结调用；忙时不排队。最多 32 条连接、全局 32 个未完结调用、单连接 16 个。一次插件响应最多等 15 秒，`send_msg` 成功回执（原 echo、`status=ok`、`retcode=0`）最多等 10 秒；超时、拒绝或断线都不会自动重发。只有成功回执计入历史。
- 历史最多 256 个会话 × 6 轮，输入和输出各限 4 KiB；最近接受的 4096 条消息用于进程内去重，包括重连。重启或去重记录淘汰后不保证去重。所有历史只在进程内存中，不跨重启。
- 未移植原 `ai-chat-plugin` 的自动回复、长期记忆、工具调用、图片、多模型回退、定时和主动消息；原 Node 插件及其数据不变。

```bash
cargo test --locked --manifest-path prototypes/rust-plugins/Cargo.toml
cargo test --locked --all-features --manifest-path prototypes/rust-plugins/Cargo.toml
```

测试用真实的本地反向 WebSocket 模拟协议端，覆盖鉴权、路由、隔离、去重和超时，不联外。
