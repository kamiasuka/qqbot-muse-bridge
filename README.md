# qqbot-muse-bridge

把 QQ 官方机器人（C2C 私聊）接到 Muse 的桥接前端（私聊）

## 架构

```text
QQ 私聊 <-> 腾讯 QQ 服务器 <-> 桥接前端（常驻服务器，WebSocket 网关）
                                   | 文件队列 + SSH
                               Muse（hook 长轮询唤醒，生成回复）
```

- 桥接前端只负责收发：连 QQ 网关、消息入队、发回复、到点发固定活动提醒，不跑模型。
- Muse 通过 hook 长轮询队列，有新私聊才被唤醒，回复经 SSH 交回前端被动回复。
- 主动推送（早报等）由 Muse 定时任务生成文本，调用 `tools/remote_queue.py proactive` 分段发送。

## 功能

- 私聊问答：白名单只认本人 openid；`/ping` 健康检查，`/whoami` 获取自己的 openid
- 图片/语音附件入队，Muse 下载后看图/转写再回复
- 最近 50 轮对话上下文随唤醒带给 Muse；连发消息按序处理
- 回复失败最多重试 3 次进死信并主动通知；长回复/早报分段断点续发
- 工作日活动提醒（默认周一至周五 09:00-11:00、14:00-21:00 整点，错过 15 分钟内补发）
- 发送检查 QQ 接口错误码，不把失败误记为成功

## 部署（桥接服务器）

```bash
# 依赖：Python 3.11+，aiohttp
pip install -r requirements.txt   # 或 apt install python3-aiohttp
cp .env.example .env              # 填 AppID/AppSecret，chmod 600 .env
python3 bot.py --dry-run          # 自检
python3 bot.py                    # 前台运行；生产用 systemd 托管
```

systemd unit 模板见 `templates/qqbot-ws.service.tmpl`（`ensure_service.py` 可渲染）。
首次运行白名单留空，私聊机器人发 `/whoami` 拿到 openid 填入 `QQ_ALLOWED_OPENID` 后重启。
若主动推送目标与私聊 openid 不同，另填 `QQ_PROACTIVE_OPENID`。

注意：同一只机器人不能两个程序同时连网关。切换时先停旧渠道，再启动本服务。

## Muse 侧

`tools/remote_queue.py` 通过 SSH 访问桥接队列，配置走环境变量：

```bash
export QQ_BRIDGE_HOST=<桥接服务器IP>
export QQ_BRIDGE_USER=root
export QQ_BRIDGE_DIR=/app/qqbot-muse
python3 tools/remote_queue.py wait 240        # 长轮询等新消息（JSON 输出）
echo "回复文本" | python3 tools/remote_queue.py reply <队列文件名>
echo "早报文本" | python3 tools/remote_queue.py proactive --numbered
```

Muse hook 脚本逻辑示例见 `docs/hook-example.sh`；实际部署时 hook 调用
`remote_queue.py wait 240` 长轮询，消息到达即唤醒 Muse。

## 安全

- `.env` 权限必须 0600，程序会拒绝更宽松的权限；密钥不要进 git、聊天或日志。
- 队列与历史记录含私聊原文，`queue/`、`state/` 已在 .gitignore 中。
- SSH 建议用密钥并限制来源；`remote_queue.py` 的主机/用户/目录全部走环境变量。

## 测试

```bash
python3 -m unittest discover -s tests -v
```
