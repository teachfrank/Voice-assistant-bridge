"""
智能语音提示助手 - 云服务桥接程序
=====================================

部署于 Render/Railway 免费云平台，负责：
1. 监控微信新消息（通过微信网页协议）
2. 将消息推送到 iPhone（Bark 推送 / APNs 推送）
3. 提供 REST API 供 iOS App 查询

部署方式（Render 免费层）：
    render.yaml 已配置，一键部署即可

环境变量（在 Render Dashboard 中设置）：
    BARK_KEY: Bark 推送 Key（从 Bark App 获取）
    APNS_KEY_ID: Apple APNs Key ID（可选）
    APNS_TEAM_ID: Apple Team ID（可选）
    APNS_AUTH_KEY: Apple APNs Auth Key 内容（可选）
"""

import os
import json
import time
import asyncio
import hashlib
import logging
from datetime import datetime
from typing import Optional
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import uvicorn

# 配置日志
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ============================================================
# 数据存储（内存 + 定期持久化）
# ============================================================

class MessageStore:
    """消息存储"""
    def __init__(self):
        self.messages: list[dict] = []
        self.devices: dict[str, dict] = {}  # device_token -> info

    def add_message(self, msg: dict):
        msg["id"] = hashlib.md5(
            f"{msg.get('sender_name')}{msg.get('content')}{msg.get('timestamp')}".encode()
        ).hexdigest()[:12]
        msg["timestamp"] = msg.get("timestamp", time.time())
        msg["is_read"] = False
        self.messages.insert(0, msg)
        # 保留最近 500 条
        if len(self.messages) > 500:
            self.messages = self.messages[:500]

    def get_unread(self) -> list[dict]:
        return [m for m in self.messages if not m.get("is_read")]

    def mark_read(self, msg_id: str):
        for m in self.messages:
            if m["id"] == msg_id:
                m["is_read"] = True

    def register_device(self, token: str, info: dict):
        self.devices[token] = {
            **info,
            "registered_at": time.time()
        }

store = MessageStore()

# ============================================================
# 应用生命周期
# ============================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用启动/关闭"""
    logger.info("🚀 智能语音助手云服务启动")

    # 启动微信消息监控（异步，不阻塞启动）
    asyncio.create_task(start_wechat_monitor())

    yield

    logger.info("🛑 云服务关闭")

app = FastAPI(
    title="智能语音助手 - 云桥接服务",
    version="1.0.0",
    lifespan=lifespan,
)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ============================================================
# 微信消息监控
# ============================================================

async def start_wechat_monitor():
    """
    启动微信消息监控

    方案 A（优先）：使用 itchat 库（微信网页协议）
    方案 B（备选）：使用 WeChat Official Account API
    方案 C（备选）：用户自行转发消息到本服务

    注意：微信网页协议对部分账号有限制，
    如果 itchat 不可用，请参考 README 使用备用方案。
    """
    try:
        logger.info("📡 正在初始化微信监控...")

        import itchat
        from itchat.content import TEXT, SHARING, PICTURE, VOICE, VIDEO

        # 微信消息回调
        @itchat.msg_register([TEXT, SHARING], isFriendChat=True, isGroupChat=True)
        def on_message(msg):
            """收到私聊/群聊文本消息"""
            try:
                is_group = msg.get("FromUserName", "").startswith("@@")
                actual_name = msg.get("ActualNickName", "")
                from_user = msg.get("User", {})
                sender_name = actual_name or from_user.get("NickName", "未知")

                content = msg.get("Text", "")
                if not content:
                    return

                # 构造消息
                message = {
                    "sender_name": sender_name,
                    "content": content,
                    "group_name": from_user.get("NickName") if is_group else None,
                    "is_group": is_group,
                    "timestamp": time.time(),
                }

                store.add_message(message)
                logger.info(f"📩 新消息: {message['sender_name']}: {message['content'][:30]}...")

                # 立即推送到所有注册设备
                asyncio.create_task(push_to_all_devices(message))

            except Exception as e:
                logger.error(f"消息处理异常: {e}")

        # 在后台线程启动微信
        import threading
        def run_itchat():
            # 使用热登录（首次需扫码，后续自动恢复）
            itchat.auto_login(
                hotReload=True,
                enableCmdQR=2,  # 控制台显示二维码
                statusStorageDir="itchat_session"
            )
            itchat.run()

        thread = threading.Thread(target=run_itchat, daemon=True)
        thread.start()
        logger.info("✅ 微信监控已启动")

    except ImportError:
        logger.warning("⚠️ itchat 未安装，微信监控未启动。请运行: pip install itchat-uos")
    except Exception as e:
        logger.error(f"❌ 微信监控启动失败: {e}")

# ============================================================
# 消息推送
# ============================================================

async def push_to_all_devices(message: dict):
    """将消息推送到所有已注册的设备"""
    tasks = []

    # 推送到 Bark
    bark_key = os.getenv("BARK_KEY")
    if bark_key:
        tasks.append(push_via_bark(bark_key, message))

    # 推送到 iOS App（APNs）
    if os.getenv("APNS_KEY_ID"):
        tasks.append(push_via_apns(message))

    if tasks:
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for r in results:
            if isinstance(r, Exception):
                logger.error(f"推送失败: {r}")


async def push_via_bark(bark_key: str, message: dict):
    """通过 Bark 推送到 iPhone"""
    import httpx

    title = message["sender_name"]
    body = message["content"]

    if message.get("is_group"):
        group = message.get("group_name", "群聊")
        title = f"[{group}] {title}"

    # Bark 支持 critical alert（即使静音模式也会响）
    url = f"https://api.day.app/{bark_key}/{title}/{body}"
    params = {
        "sound": "bell.caf",
        "isArchive": "1",
        "level": "active",  # 亮屏显示
        "group": "WeChat",
    }

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(url, params=params)
            logger.info(f"📲 Bark 推送: HTTP {resp.status_code}")
    except Exception as e:
        logger.error(f"Bark 推送失败: {e}")


async def push_via_apns(message: dict):
    """通过 Apple APNs 推送到 iOS App"""
    try:
        from apns2.client import APNsClient
        from apns2.payload import Payload

        key_id = os.getenv("APNS_KEY_ID")
        team_id = os.getenv("APNS_TEAM_ID")
        auth_key_path = os.getenv("APNS_AUTH_KEY_PATH", "/etc/apns/key.p8")
        bundle_id = os.getenv("APNS_BUNDLE_ID", "com.voiceassistant")

        payload = Payload(
            alert={
                "title": message["sender_name"],
                "body": message["content"],
            },
            sound="default",
            badge=len(store.get_unread()),
            custom={
                "message": message,
            }
        )

        client = APNsClient(auth_key_path, key_id, team_id, use_sandbox=False)

        for token in store.devices:
            client.send_notification(token, payload, topic=bundle_id)

        client.close()
        logger.info(f"📲 APNs 推送完成")
    except ImportError:
        logger.warning("apns2 未安装，APNs 推送不可用")
    except Exception as e:
        logger.error(f"APNs 推送失败: {e}")

# ============================================================
# REST API
# ============================================================

# --- 设备注册 ---

class DeviceRegisterRequest(BaseModel):
    device_token: str
    platform: str = "ios"
    app_version: str = "1.0"
    timezone: str = "Asia/Shanghai"
    language: str = "zh"

@app.post("/api/register")
async def register_device(req: DeviceRegisterRequest):
    """注册设备（iOS App 启动时调用）"""
    store.register_device(req.device_token, req.model_dump())
    logger.info(f"📱 设备已注册: {req.device_token[:16]}...")
    return {"status": "ok", "devices": len(store.devices)}


# --- 消息查询 ---

@app.get("/api/messages/unread")
async def get_unread_messages():
    """获取未读消息列表"""
    messages = store.get_unread()
    return messages


@app.post("/api/messages/{msg_id}/read")
async def mark_message_read(msg_id: str):
    """标记消息已读"""
    store.mark_read(msg_id)
    return {"status": "ok"}


# --- 手动推送（备选方案：用户或外部系统主动推送消息） ---

class MessagePushRequest(BaseModel):
    sender_name: str
    content: str
    group_name: Optional[str] = None
    is_group: bool = False

@app.post("/api/push")
async def manual_push_message(req: MessagePushRequest):
    """
    手动推送消息（备用接口）

    当微信自动监控不可用时，用户可通过此接口手动推送消息。
    例如配合 iOS 快捷指令使用。
    """
    message = req.model_dump()
    message["timestamp"] = time.time()

    store.add_message(message)
    await push_to_all_devices(message)

    return {"status": "ok", "message_id": message.get("id")}


# --- 健康检查 ---

@app.get("/api/health")
async def health_check():
    """健康检查"""
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "messages_stored": len(store.messages),
        "unread": len(store.get_unread()),
        "devices": len(store.devices),
        "bark_configured": bool(os.getenv("BARK_KEY")),
        "apns_configured": bool(os.getenv("APNS_KEY_ID")),
    }


# --- 首页 ---

@app.get("/")
async def index():
    return {"service": "智能语音助手云桥接服务", "version": "1.0.0"}


# ============================================================
# 启动入口
# ============================================================

if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
