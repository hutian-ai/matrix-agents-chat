# 聊天图片输入

当前入口仍为 Hutian OS，Matrix 保存已授权的原图和消息。可选宿主下载并核对附件后，将图片作为 Dock `execute.attachments` 传递；普通文件继续通过 `prepare.files`。不改变房间权限、原事件/运行身份、原会话恢复或未知结果不重派规则。

图片不再写入执行设备的 skills/attachments。宿主的跨进程输入清单属于一次性传输材料：读取后删除，私有执行观察文件只记录图片 MIME、大小与摘要，不再复制 base64。失败后仍观察原运行；重开一次明确的新请求可从 Matrix 重新取图。历史遗留附件不在本次自动清理。

执行前要求 inventory 声明 `capabilities.promptCapabilities.image: true`；旧 Daemon 或不支持图片的 Harness 明确提示，不能静默丢图或改走文件读取。无提交的失败与提交后未确认分开报告。单图 8 MiB、每次全部附件合计 16 MiB，保留现有最多 5 个聊天附件。原生 Harness 如何保存图片不由 Matrix/Dock 协议担保。

本次为源码候选；不宣称已更新正在运行的设备后台或公开发行包。

实际存储边界：ACPX 0.22.0 会把图片 base64 保存到自身会话镜像，Codex 也持有原生会话图片。这次消除的是设备 skills 下的额外图片文件和宿主传输清单，不能据此声称运行设备不落盘。ACPX 镜像沿用 Dock 的状态容量与显式 `forgetSession` 清理；不额外加入图片缓存、压缩、定时删除或删除用户的原生会话。当前 Web 的附件按钮已为纯附件消息补充“请查看所附文件。”，本轮没有改 UI。

Local 验证：通过实际 `host/dock-runtime.mjs` → 公开 SDK → loopback Server → 独立 Daemon → Codex ACP，发送前删除合成图片源文件后，Codex 正确返回四组随机码；图片未出现在设备附件目录，同轮普通文本文件仍正常落入准备目录。宿主清单已删除，执行观察只留图片摘要。当前 dsh 报告 image=false，确认失败为 `not_submitted`，没有静默降级。沿用既有检查，无新增测试框架；私有证据在 Dock `.local/image-input-acceptance/`。

检查范围：Dock `pnpm check` 覆盖构建、类型、既有确定性测试与面板；宿主 `pnpm check`、执行桥语法和差异空白检查通过。只扩展既有用例验证图片更换导致身份冲突、缺失能力明确拒绝；无新增永久测试文件。短路径验证额外覆盖大小、图片单独输入与清理失败，不删除调用方自有清单。额外 ESLint 检查仍报告基线已有问题：Dock 4 条、宿主 1 条，已对 HEAD 源码复现，没有本轮新增项。浏览器点击上传、远程设备和发行包未在本轮重新验收。
