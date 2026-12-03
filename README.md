# 智慧工厂 · 本地开发

当前可运行阶段 0 的**离线钉钉入站受理验证**和 **Windows 本机 Stream 收件联调**。`deer-flow/` 为固定提交 `ae53197923e58402bca5cecdcff5f95bb312ba89` 的上游工作副本，未改动其默认行为。`factory_ops/intake.py` 是独立的受理处理器，尚未安装到真实 Gateway。`前端效果/` 是示例界面，不展示此测试的数据。

## 重现阶段 0

需要 Python 3.12、uv 和已启动的 Docker（Linux 容器）。在项目根目录运行：

```powershell
uv venv --python 3.12 .venv
uv pip install --python .venv/Scripts/python.exe -r requirements-intake.txt
.venv/Scripts/python.exe -m unittest discover -s tests -v
```

测试用钉钉官方 SDK 构造回调，并在新的 `postgres:16.13-bookworm` 临时容器中建表，端口仅绑定本机且随机选择；不使用环境里的客户数据库连接，测试结束停止容器。SDK 路由测试替代的是网络传输，不是数据库。只处理明确 @ 的白名单群内文本；附件、空文本和缺少业务消息 ID 的消息不产生受理号。`R-…` 仅表示受理记录已持久化，不是业务事项编号，也不是员工已读或已收到钉钉消息的证明。

## 下一项外部验证

### Windows 本机 Stream 收件联调

机器人已按 Stream 模式发布并加入测试群后，在本机项目根目录的 PowerShell 运行：

```powershell
.\.venv\Scripts\python.exe -m factory_ops.stream_check
```

按提示输入应用的 Client ID 和 Client Secret。密钥隐藏输入，仅保存在进程内。看到“Stream 已连接”后，用测试账号在指定群里从 `@` 名单选中机器人，消息正文只填窗口显示的本次联调码。终端出现“联调成功”即证明钉钉已把该条群消息送到本机。随后同一账号在同一群再次 @ 机器人发送文本，终端会打印收件提示。保持窗口打开，按 `Ctrl+C` 停止，重启后重新绑定。

此入口只验证收件，既不发送群回复也不记录正文。

### Windows 本机双向收发与落库联调

收件通了之后，运行双向联调入口（自动起停临时 PostgreSQL 容器，验证绑定、群回复、主动单聊探测及 `R-…` 受理号落库回执）：

```powershell
.\.venv\Scripts\python.exe -m factory_ops.roundtrip_check
```

按提示输入 Client ID 和 Client Secret，先在测试群 `@` 机器人发送联调码完成绑定并查看群回复与主动单聊探测结果，再在同群 `@` 机器人发任意文本，验证写入临时库并收到群内 `R-…` 回执。按 `Ctrl+C` 停止并自动销毁临时库。

真实通道要先指定隔离的测试企业、测试群、两位同意参与的成员和测试应用。凭据在客户机器上经授权配置，不要发到聊天。不得同时启用绕过准入的默认钉钉回调；不得把该处理器直接挂到接受任意 JSON 的公网 HTTP 入口。接入点必须来自已认证的 Stream 连接，并在投产前另验 SDK 日志、成员撤权及端到端主动触达。当前未启动真实监听或模型调用。规范与进度见 [docs/progress.md](docs/progress.md)。
