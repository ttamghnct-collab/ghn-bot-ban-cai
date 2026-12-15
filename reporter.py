"""Gửi báo lỗi qua Telegram chỉ bằng thư viện có sẵn của Python.
Vẫn hoạt động khi các thư viện khác (aiogram, playwright...) bị hỏng."""
import hashlib, json, os, platform, sys, time, traceback, urllib.request

import config
ROOT = config.DATA_DIR
VERSION = "2.8.4"


def _env():
    try:
        return config.load()
    except Exception:
        return {}


def send_admins(text, html=False):
    cfg = _env()
    token = cfg.get("BOT_TOKEN", "")
    admins = [a for a in cfg.get("ADMIN_IDS", "").replace(" ", "").split(",") if a]
    for i in range(0, len(text), 3900):
        chunk = text[i:i + 3900]
        for a in admins:
            data = {"chat_id": a, "text": chunk}
            if html:
                data["parse_mode"] = "HTML"
            try:
                req = urllib.request.Request(
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    data=json.dumps(data).encode(), headers={"Content-Type": "application/json"})
                urllib.request.urlopen(req, timeout=15).read()
            except Exception:
                pass


def env_info():
    return f"bot v{VERSION} | Python {platform.python_version()} | {platform.platform()}"


def crash(title):
    """Báo lỗi làm bot dừng hẳn. Cùng một lỗi chỉ báo 1 lần mỗi 30 phút."""
    tb = traceback.format_exc()
    key = hashlib.md5(tb.encode()).hexdigest()
    mark = os.path.join(ROOT, ".last_crash")
    try:
        old_key, old_t = open(mark).read().split()
        if old_key == key and time.time() - float(old_t) < 1800:
            return
    except Exception:
        pass
    try:
        open(mark, "w").write(f"{key} {time.time()}")
    except Exception:
        pass
    send_admins(f"🛑 BOT DỪNG ĐỘT NGỘT – {title}\n(copy toàn bộ tin này gửi Claude)\n\n"
                f"Thời gian: {time.strftime('%d/%m/%Y %H:%M:%S')}\n{env_info()}\n\n{tb[-3000:]}\n"
                "Bot sẽ tự khởi động lại sau 10 giây.")
