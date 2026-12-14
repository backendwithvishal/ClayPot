import os
import requests
import gvl

TELEGRAM_API_BASE = "https://api.telegram.org"


def _get_telegram_settings():
    """Resolve Telegram bot token and default chat ID from env or config.json."""
    tg_cfg = (gvl.config.get("telegram") or {}) if isinstance(getattr(gvl, "config", None), dict) else {}
    bot_token = (os.environ.get("TELEGRAM_BOT_TOKEN") or tg_cfg.get("bot_token") or "").strip()
    chat_id = str(os.environ.get("TELEGRAM_CHAT_ID") or tg_cfg.get("chat_id") or "").strip()
    return bot_token, chat_id


def send_to_telegram(message, image_path="pump.jpg", chat_id=None):
    """Send an HTML Telegram alert via Bot API, attaching image_path if it exists."""
    bot_token, default_chat_id = _get_telegram_settings()
    target_chat_id = str(chat_id or default_chat_id or "").strip()

    if not bot_token or bot_token == "your-telegram-bot-token":
        print("⚠️ Telegram bot_token not configured (set TELEGRAM_BOT_TOKEN or config.json telegram.bot_token); skipping alert.")
        return False

    if not target_chat_id:
        print("⚠️ Telegram chat_id not configured; skipping alert.")
        return False

    resolved_image = None
    if image_path:
        if os.path.isfile(image_path):
            resolved_image = image_path
        else:
            local_candidate = os.path.join(os.path.dirname(__file__), image_path)
            if os.path.isfile(local_candidate):
                resolved_image = local_candidate

    if resolved_image:
        url = f"{TELEGRAM_API_BASE}/bot{bot_token}/sendPhoto"
        with open(resolved_image, "rb") as photo_file:
            response = requests.post(
                url,
                data={"chat_id": target_chat_id, "caption": message, "parse_mode": "HTML"},
                files={"photo": photo_file},
                timeout=15,
            )
    else:
        url = f"{TELEGRAM_API_BASE}/bot{bot_token}/sendMessage"
        response = requests.post(
            url,
            json={"chat_id": target_chat_id, "text": message, "parse_mode": "HTML"},
            timeout=15,
        )

    response.raise_for_status()
    return True
