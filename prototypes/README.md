# TRSS-Yunzai 双通道试验
基线：TimeRainStarSky/Yunzai `32a71230ad1ad88ab951404a58095f03084fb9af`。
不改上游 JS 文件，不替换生产机器人，不修改已有插件的数据。

| 通道 | 处理链路 | 适用范围 |
|---|---|---|
| 兼容通道 | OneBot v11 → Rust 入口 → 原 TRSS-Yunzai / Node.js | 原来的 JS 插件、适配器、配置与数据保持原样 |
| 原生通道 | OneBot v11 → Rust 原生宿主 → Rust AI Chat 实验插件 | 新写的 Rust 插件。可接旧记忆快照；尚未完全替代 Node AI Chat |

Rust 入口只接一个固定上游，不复制事件、不做双写、断线不缓存、不补发。**同一个 Bot 账号只配置其中一个反向 WS 地址。** 需要两套同时运行时，给它们用不同的测试账号；不要把同一个协议端的事件同时发往两个地址。两套的数据不自动双向同步；原生通道可从旧插件制作独立的本地数据快照。

## 兼容通道：一个传输层替换实验

Node 仍按原来方式启动，原有 OneBot v11 适配器仍负责事件标准化、JSON 解析和 JS 插件分发。入口不改写消息段、事件 ID、回复或 `echo`。

在仓库根目录安装原项目的 Node 依赖后：

```sh
cargo build --locked --release --manifest-path prototypes/onebot-ingress/Cargo.toml
export INGRESS_TOKEN="$(openssl rand -hex 24)"
# 若原 Yunzai 配置了 Authorization 鉴权，再设置独立的后端令牌：
# export INGRESS_UPSTREAM_AUTH='Bearer <Yunzai 后端专用令牌>'
prototypes/onebot-ingress/target/release/trss-onebot-ingress
```

让**同机的 OneBot v11 测试账号**的通用反向 WS 连到
`ws://127.0.0.1:5801/OneBotv11`。协议端 Access Token 应通过
`Authorization: Bearer <INGRESS_TOKEN>` 发送。默认后端是 `ws://127.0.0.1:2536/OneBotv11`。
`INGRESS_LISTEN` 可换本机端口；`INGRESS_UPSTREAM` 可改为另一个数字回环地址的同一路径。
仅支持通用 WS，不支持分开连接的 API/事件角色、其他适配器、HTTP 回调、跨主机 TLS。单条消息 16 MiB、最多 16 对活动连接；无应用层消息缓存。Node 原监听端仍按原配置工作，不要在公网暴露原端口绕开入口。
回滚只需把测试协议端的 WS 地址与令牌换回原配置，不需迁移 JS 插件或数据。

### 离线核对（不连 QQ、Redis 或模型）
```sh
cargo fmt --check --manifest-path prototypes/onebot-ingress/Cargo.toml
cargo clippy --locked --all-targets --manifest-path prototypes/onebot-ingress/Cargo.toml -- -D warnings
cargo test --locked --manifest-path prototypes/onebot-ingress/Cargo.toml
cargo build --locked --release --manifest-path prototypes/onebot-ingress/Cargo.toml
node prototypes/onebot-ingress/test/e2e.mjs
```
测试启动独立临时 Node 主进程、真实 OneBot 适配器和真实 JS 插件加载/执行链。只把 Redis 换成内存测试替身，插件使用最小合成命令而非旧版 AI Chat。对比直连与入口下的群/私聊/提及/二进制事件回复，并检查鉴权、回执和重连。串行回环时延、进程 RSS 仅供本机诊断，不能等同生产吞吐、内存收益或 AI 生成延迟。

## 原生通道
详见 [原生 Rust 插件宿主与 AI Chat](rust-plugins/README.md)。原生宿主单独运行。在同机测试时，协议端可直接连其本机地址，或启动另一份 Rust 入口，把该入口的 `INGRESS_UPSTREAM` 指到原生宿主。后一种方式须把原生宿主的认证值配置到该入口的 `INGRESS_UPSTREAM_AUTH`。

可用同一套转发器再起第二个进程，例如监听 `127.0.0.1:5811`，固定转发至
`ws://127.0.0.1:5802/OneBotv11`，其外侧令牌与兼容通道令牌分别设置。**5801 对应 Node，5811 对应原生**只是同机示例；不在两个地址上同时配置同一账号。
建议在测试账号上先用离线提供器核对账号、群、私聊隔离；不把测试 Bot 的 token 放进命令历史、日志或仓库。

### 核对双通道接线
先按本页和原生 README 编译两个 release 工件，再在仓库根目录运行：
```sh
node prototypes/test-native-through-ingress.mjs
```
这会用独立环回端口和临时令牌启动原生宿主及第二条入口，比对直接连接原生和通过入口连接原生的离线回复，并核对群聊追问、私聊无串历史。旧 Node 通道由前面的 e2e 用例独立核对。两项都不连接真实账号或发送付费模型请求。
