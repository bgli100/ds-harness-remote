# DSH Remote 跨端回归

修改插件后运行 `pnpm --filter ./packages/plugin check`、`pnpm --filter ./packages/plugin test` 和 `pnpm --filter ./packages/plugin build`，再运行 `node scripts/verify-dsh-plugin.mjs` 与 `node scripts/check-repository-contracts.mjs`。共享载体或传输变动同时验证对应的 `client-core`、`webrtc` 或移动端包。自动化使用隔离的临时 HOME 和测试会话。跨端用例记录 Host、PC、DSH Go 的版本与结果。

| 验收范围 | 自动化入口 | 跨端检查 |
| --- | --- | --- |
| 凭据刷新、设备发现和版本 | `server-api.test.ts`、`client-runtime.test.ts`、`host-pairing.test.ts` | PC 冷启动能读取 Host 列表。模拟直连刷新失败后检查配置的 TLS 线路，核对在线状态、DSH 版本和插件版本。 |
| 私有 TURN、重连和热重载 | `workspace-selection-resume.test.ts`、`client-reconnect.test.ts`、`client-reconnect-relay.test.ts`、`host-reconnect-recovery.test.ts`、`hmr-safe-settings.test.ts`、`adaptive-transport.test.ts` | PC 通过配置的私有 TURN 连接。从空工作区进入 Remote，再从侧栏打开另一工作区的会话。后台继续读取另一条最近查看的会话时，断线和重载后仍恢复前台会话。列表暂缺会话时保留恢复目标，待发送消息只交付一次。 |
| 会话分类、归属和排序 | `workspace-carrier-compat.test.ts`、`workspace-selection-resume.test.ts`、`codex-domain.test.ts`、`codex-virtual-harness.test.ts`、`hive.test.ts` | 手机在非默认工作区创建 Codex 会话。PC 将其放到正确 Codex 工作区并按活动时间刷新，保留原有未分组语义。PC 连接 Codex 后从侧栏添加工作区，浏览远程主机另一目录，确认项目出现在 Codex 列表里并能新建会话。切换工作区后保持选择并同步 Codex 会话标题。 |
| 历史、实时状态和去重 | `codex-client.test.ts`、`codex-virtual-harness.test.ts`、`session-history-cache.test.ts`、`codex-subsystems.test.ts`、`hive.test.ts` | 连续切换会话、工作区和连接，打开运行中与已结束的会话，确认历史和分页都会加载。重连时同时恢复多路历史读取，核对同一连接的传输排队、取消后释放名额，以及剩余请求继续加载。含图会话翻到最早一页时模拟断线和热重载，核对历史边界和恢复游标，并确认实时订阅继续接收后续消息。PC 与手机交错发送，两边实时显示一次，顺序与会话归属正确。完成或打断后会话和侧栏停止转动，旧消息不会在末尾重播。 |
| 模型、思考档、标题和额度 | `codex-virtual-harness.test.ts`、`codex-auto-title.test.ts`、`client-control.test.ts`、`hive.test.ts` | DSH Go 单独冷启动即可读模型和思考档。两端切换模型和思考档后确认下一轮生效。核对正式标题同步、PC 底栏周额度及重置时间、手机所支持的账号接口与 `/quota`。 |
| 权限投影、创建和修改 | `codex-domain.test.ts`、`codex-virtual-harness.test.ts`、`hive.test.ts` | PC 新建 Codex 会话默认 YOLO，首条消息前可切换权限。打开既有空闲和运行中会话，核对 Host 当前或最后确认的权限。覆盖线程卸载、连续重连及恢复轮次后再次确认权限。最后确认值用于显示，生效权限以 Codex 回报为准。DSH Go 修改模式后检查确认结果。 |
| 插话、中断和执行归属 | `codex-domain.test.ts`、`codex-thread-lifecycle.test.ts`、`codex-virtual-harness.test.ts`、`codex-steering-echoes.test.ts`、`hive.test.ts` | 在另一端启动一个等待工具结果的长轮次，分别从 PC 和手机插话及中断。订阅切换后仍定位当前轮次。轮次恰好完成时检查恢复行为和消息去重。让 PC 在插话送达后、看到回执前断线，重连后检查回执归属。长轮次的开头被分页截掉时，核对已送达的插话仅在历史中出现一次，待确认气泡收起。 |
| 图片、文件与编辑补丁 | `desktop-upload-receipts.test.ts`、`remote-file-upload.test.ts`、`workspace-upload-authority.test.ts`、`lan-upload.test.ts`、`codex-virtual-harness.test.ts`、`hive.test.ts` | 两端发送图片和文件。图片发送后立即出现在会话中，重进仍可打开原图。测试附件归属及跨会话隔离。Codex 编辑后两端显示对应的 diff，历史回看时补丁仍归属原工具调用。 |
| 归档和 PC 永久删除 | `codex-domain.test.ts`、`codex-virtual-harness.test.ts`、`codex-session-menu.test.ts` | 用可丢弃会话验证归档和删除。两端刷新后核对列表和历史，确认永久删除只作用于所选会话。手机走其支持的操作。 |
| 发布和自动更新 | `verify-dsh-plugin.mjs`、`check-repository-contracts.mjs`、`sync-desktop-fork.py` | 从同一提交更新 Host 和已解压 PC 插件，核对两侧清单、构建产物和本地配置。验证更新提示消失、私有 TURN 和控制线路继续工作、失败时回滚和已有会话可恢复。 |
