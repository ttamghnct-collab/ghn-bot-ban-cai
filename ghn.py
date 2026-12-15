"""Điều khiển Chromium riêng (Playwright) để thao tác trên GHN Lastmile."""
import asyncio, contextlib, functools, json, logging, os, re, shutil, time
from playwright.async_api import async_playwright, TimeoutError as PWTimeout
import ghn_sel as S

import config
log = logging.getLogger("bot")
ROOT = config.DATA_DIR
PROFILES = {w: config.path(n) for w, n in config.PROFILE_NAMES.items()}   # mỗi luồng 1 trình duyệt + đăng nhập riêng
PROFILE = PROFILES[1]
SHOTS = config.path("shots")
os.makedirs(SHOTS, exist_ok=True)


TRIP_OWNER = {}   # mã chuyến -> "3177126 - Nguyễn Thành Trung" (nhớ trong lúc bot chạy)
OWNER_RE = re.compile(r"(\d{6,8}\s*-\s*[^\n|]{3,60}?)\s*(?:\n|\||Đang|$)")


_SHARED = {w: {"pw": None, "ctx": None, "last": 0.0, "mode": None, "active": 0, "home": None, "tabs": set(),
               "crash": set(), "fixed": {}, "cdp": {}}
           for w in PROFILES}
_LAUNCH = {w: asyncio.Lock() for w in PROFILES}
SHOWING_W = {}           # 2.5.1: số cửa sổ đang mở cho người dùng theo từng luồng


def printer_ready(worker):
    return os.path.exists(os.path.join(PROFILES[worker], ".ghn_printer_ready"))


def printer_reset(worker=None):
    for w in ([worker] if worker else list(PROFILES)):
        try:
            os.remove(os.path.join(PROFILES[w], ".ghn_printer_ready"))
        except OSError:
            pass


async def close_shared(worker=None):
    """Tắt trình duyệt chung của 1 luồng (worker=1/2) hoặc tất cả (None)."""
    for w in ([worker] if worker else list(_SHARED)):
        sh = _SHARED[w]
        ctx, pw = sh["ctx"], sh["pw"]
        sh.update(ctx=None, pw=None, mode=None, active=0, home=None, tabs=set(), fixed={}, cdp={})
        try:
            if ctx:
                await ctx.close()
        except Exception:
            pass
        try:
            if pw:
                await pw.stop()
        except Exception:
            pass


async def _kill_orphans(worker):
    """Trình duyệt cũ còn sót (bot bị tắt ngang, khởi động lại…) giữ hồ sơ của luồng này -> tắt trước khi mở mới,
    nếu không trình duyệt sẽ mở thêm cửa sổ vào tiến trình cũ và cửa sổ bị treo dồn lại."""
    try:
        import procs
        n = await asyncio.to_thread(procs.kill_profile_browsers, [PROFILES[worker]])
        if n:
            log.info("Don %s tien trinh trinh duyet cu cua luong %s", n, worker)
            await asyncio.sleep(1)
    except Exception:
        pass


# 2.7.0: mỗi luồng treo sẵn mỗi chức năng 1 thẻ, dùng đi dùng lại, KHÔNG mở/đóng thẻ theo lệnh.
# khoá -> (tên thẻ, các công tắc tính năng cần thẻ này – bật 1 cái là mở)
# 2.8.1: mọi mục của Lastmile dùng CHUNG 1 thẻ (bot chuyển mục bên trong trang, mỗi luồng 1 lệnh mỗi lúc) -> 9 thẻ còn 4.
TABS = {"lm": ("Lastmile", ()), "rd": ("Rã dư", ("FEAT_RD",)), "dc": ("Địa chỉ", ("FEAT_DC",)), "ck": ("Cồng kềnh", ("FEAT_CK",))}
RD_CACHE = config.path("rd_kien.txt")        # mã kiện đang rã (bot.py dùng chung file này)


def wanted_tabs():
    return [k for k, (_, feats) in TABS.items() if k == "lm" or any(config.live_value(f, "1") == "1" for f in feats)]


def tab_ok(w, key):
    """Thẻ của chức năng này đã mở sẵn và đang ở trong hệ thống (không phải trang trắng / trang đăng nhập)?"""
    pg = _SHARED[w]["fixed"].get(key)
    return bool(pg and not pg.is_closed() and pg not in _SHARED[w]["crash"]
                and pg.url.startswith(S.BASE) and "login" not in pg.url.lower())


def missing_tabs(w):
    return [k for k in wanted_tabs() if not tab_ok(w, k)] if _SHARED[w]["ctx"] else []


class _Net:
    """Theo dõi yêu cầu dữ liệu (xhr/fetch) của 1 thẻ -> biết trang đã tải dữ liệu MỚI hay chưa. Chỉ đọc."""
    def __init__(self, page):
        self.done, self.open, self.last, self.blocked = 0, {}, time.time(), False
        page.on("request", self._req)
        page.on("requestfinished", lambda r: self._end(r))
        page.on("requestfailed", lambda r: self._end(r, False))
        page.on("response", self._res)

    def _req(self, r):
        if r.resource_type in ("xhr", "fetch"):
            self.open[r] = self.last = time.time()

    def _end(self, r, ok=True):
        if self.open.pop(r, None):
            self.last = time.time()
            self.done += ok

    def _res(self, r):
        if r.request.resource_type in ("xhr", "fetch") and r.headers.get("cf-mitigated") == "challenge":
            self.blocked = True              # Cloudflare đòi xác minh ngay ở yêu cầu dữ liệu bên trong trang
            self.done -= 1

    async def new_data(self, n, timeout=6, calm=0.5):
        """Chờ có ít nhất 1 phản hồi sau mốc n và mạng yên `calm` giây. -> True nếu đã có dữ liệu mới."""
        end = time.time() + timeout
        while time.time() < end:
            busy = any(time.time() - t < 10 for t in self.open.values())     # bỏ qua kết nối treo lâu
            if self.done > n and not busy and time.time() - self.last > calm:
                return True
            await asyncio.sleep(0.1)
        return self.done > n


def on_tab(key):
    """Hàm chạy trên thẻ cố định `key`. Xong xuôi thì trả về thẻ trước đó; lỗi thì ở lại để chụp ảnh đúng thẻ."""
    def deco(fn):
        @functools.wraps(fn)
        async def run(self, *a, **k):
            old = self.key, self.page
            await self.use(key)
            r = await fn(self, *a, **k)
            if old[0] and not old[1].is_closed():
                self.key, self.page = old
            return r
        return run
    return deco


HOME_HTML = """<!doctype html><meta charset="utf-8"><title>GHN-BOT · Luồng %(w)s</title>
<body style="margin:0;height:100vh;display:flex;align-items:center;justify-content:center;font-family:Segoe UI,sans-serif;
background:#F6F8F7;color:#1A1F1E;text-align:center"><div><h1 style="margin:0 0 12px">GHN-BOT · Luồng %(w)s</h1>
<p style="font-size:18px;margin:0 0 8px">Các thẻ làm việc nằm bên cạnh. Có lệnh, bot dùng lại thẻ đó, không đóng.</p>
<p style="color:#5F6866;margin:0">Cứ để cửa sổ này mở. Có thể để cửa sổ khác che lên, nhưng đừng thu nhỏ.</p></div>"""
LAST_CLEAN = {w: 0.0 for w in PROFILES}
FRONT_OK = {}                # luồng đang đăng nhập -> cửa sổ được phép hiện lên trước


async def _ensure_home(w):
    """Luôn giữ 1 thẻ chờ trong cửa sổ của luồng w: đóng thẻ cuối cùng là Chromium tự tắt. (gọi khi đang giữ _LAUNCH[w])"""
    sh = _SHARED[w]
    old = sh["home"]
    if old is not None and not old.is_closed() and old not in sh["crash"]:
        return
    free = [p for p in sh["ctx"].pages if p.url == "about:blank" and p not in sh["tabs"] and p is not old]
    sh["home"] = free[0] if free else await sh["ctx"].new_page()
    with contextlib.suppress(Exception):
        await sh["home"].set_content(HOME_HTML % {"w": w})
    home = sh["home"]
    home.on("crash", lambda *_: sh["crash"].add(home))     # thẻ chờ bị sập -> lần sau thay thẻ khác
    if old is not None and not old.is_closed():
        with contextlib.suppress(Exception):
            await old.close()
    sh["crash"].clear()


async def new_tab_behind(w):
    """Mở thẻ mới ở PHÍA SAU. ctx.new_page() làm cửa sổ đòi nhảy lên trước -> Windows tự chuyển desktop của người dùng."""
    sh = _SHARED[w]
    home = sh["home"]
    if home is None or home.is_closed() or home in sh["crash"]:
        return await sh["ctx"].new_page()
    if home not in sh["cdp"]:
        sh["cdp"][home] = await sh["ctx"].new_cdp_session(home)
    async with sh["ctx"].expect_page(timeout=10000) as info:
        await sh["cdp"][home].send("Target.createTarget", {"url": "about:blank", "background": True})
    return await info.value


async def _open_shared(w, mode):
    """Mở cửa sổ Chromium treo sẵn của luồng w. (gọi khi đang giữ _LAUNCH[w])"""
    await close_shared(w)
    await _kill_orphans(w)
    if time.time() - LAST_CLEAN[w] > 6 * 3600:      # trình duyệt đang tắt -> tranh thủ dọn rác hồ sơ
        LAST_CLEAN[w] = time.time()
        await asyncio.to_thread(clean_profile, w)
    sh = _SHARED[w]
    pw, ctx = await _launch(mode, w)
    sh.update(pw=pw, ctx=ctx, mode=mode, last=time.time())

    def gone(*_):                                   # người dùng bấm X / Chromium tự tắt -> keep_open() mở lại sau
        if sh["ctx"] is ctx:
            sh.update(ctx=None, mode=None, home=None, tabs=set(), fixed={}, cdp={}, last=time.time())
            log.warning("Cua so Chromium luong %s da bi dong", w)
    ctx.on("close", gone)
    await _ensure_home(w)


async def keep_open(w, wait=20):
    """Gọi đều khi bot chạy: cửa sổ luồng w chưa mở / vừa bị đóng quá `wait` giây -> mở lại. -> True nếu vừa mở."""
    sh = _SHARED[w]
    if sh["ctx"] or SHOWING_W.get(w) or _LAUNCH[w].locked() or time.time() - sh["last"] < wait:
        return False
    async with _LAUNCH[w]:
        if sh["ctx"] or SHOWING_W.get(w):
            return False
        try:
            if sh["pw"]:                            # cửa sổ bị bấm X: dọn phần còn lại của lần mở trước
                with contextlib.suppress(Exception):
                    await sh["pw"].stop()
                sh["pw"] = None
            await _open_shared(w, "treo")
        finally:
            sh["last"] = time.time()
    return True


async def tidy_tabs(w):
    """Rảnh rồi mà còn thẻ do lệnh trước bỏ quên -> đóng. Thẻ người dùng tự mở thì KHÔNG đụng."""
    sh = _SHARED[w]
    if not sh["ctx"] or sh["active"] > 0 or time.time() - sh["last"] < 5 or _LAUNCH[w].locked():
        return
    async with _LAUNCH[w]:
        if sh["ctx"] and sh["active"] == 0:
            await _ensure_home(w)
            for pg in list(sh["tabs"]):
                with contextlib.suppress(Exception):
                    await pg.close()
                sh["tabs"].discard(pg)


async def close_if_idle(worker):
    """Tắt trình duyệt của luồng nếu KHÔNG có lệnh nào (để làm mới khi tốn RAM / tối ưu). -> True nếu đã tắt."""
    async with _LAUNCH[worker]:
        sh = _SHARED[worker]
        if not sh["ctx"] or sh["active"] > 0:
            return False
        await close_shared(worker)
    await _kill_orphans(worker)                 # dọn tiến trình còn sót (chỉ hồ sơ của luồng này)
    return True


def browser_ram_mb(worker):
    """RAM (MB) các tiến trình Chromium của hồ sơ luồng này; None nếu không đo được."""
    try:
        import procs
        found = procs._bot_procs([PROFILES[worker]])
        if found is None:
            return None
        total = 0
        for p in found:
            try:
                total += p.memory_info().rss
            except Exception:
                pass
        return total // (1024 * 1024)
    except Exception:
        return None


async def maintain(worker, clean=False):
    """2.5.1 – gọi lúc rảnh: trình duyệt luồng này đang TẮT và không có cửa sổ mở cho người dùng thì
    tắt tiến trình sót của hồ sơ bot, ghi lại tuỳ chọn tối ưu, (clean=True) dọn rác. -> dict kết quả / None."""
    async with _LAUNCH[worker]:
        if _SHARED[worker]["ctx"] or SHOWING_W.get(worker):
            return None
        out = {"killed": 0, "freed": 0}
        try:
            import procs
            left = await asyncio.to_thread(procs._bot_procs, [PROFILES[worker]])
            if left or (left is None and clean):     # chỉ gọi lệnh tắt khi thật sự còn sót (không tốn CPU vô ích)
                out["killed"] = await asyncio.to_thread(procs.kill_profile_browsers, [PROFILES[worker]]) or 0
            if out["killed"]:
                await asyncio.sleep(1)
        except Exception:
            pass
        await asyncio.to_thread(tune_profile, worker)
        if clean:
            out["freed"] = await asyncio.to_thread(clean_profile, worker)
        return out


def browser_stats(worker):
    """Số liệu trình duyệt bot của luồng: tiến trình, RAM (MB), số thẻ đang mở."""
    out = {"procs": 0, "ram": 0, "pages": 0}
    sh = _SHARED.get(worker) or {}
    with contextlib.suppress(Exception):
        out["pages"] = len(sh["ctx"].pages) if sh.get("ctx") else 0
    try:
        import procs
        found = procs._bot_procs([PROFILES[worker]]) or []
        out["procs"] = len(found)
        for p in found:
            with contextlib.suppress(Exception):
                out["ram"] += p.memory_info().rss
        out["ram"] //= 1024 * 1024
    except Exception:
        pass
    return out


SPEEDS = {  # TOC_DO trong .env -> (hệ số thời gian chờ tối đa, nghỉ thêm sau mỗi bước – giây)
    "nhanh": (0.7, 0.05), "binhthuong": (1.0, 0.2), "cham": (1.6, 0.8), "ratcham": (2.5, 1.5)}


def speed():
    return SPEEDS.get(os.getenv("TOC_DO", "binhthuong").strip().lower(), SPEEDS["binhthuong"])


QUIET_ARGS = [  # không để Chromium "ngủ" khi cửa sổ bị cửa sổ khác che
    "--disable-backgrounding-occluded-windows", "--disable-renderer-backgrounding",
    "--disable-background-timer-throttling",
    # 2.4: tắt dịch vụ thừa của trình duyệt (bot không cần) -> nhẹ RAM, ít mạng ngầm
    "--disable-extensions", "--disable-sync", "--disable-component-update", "--no-default-browser-check",
    # 2.5.1: tối ưu thêm – bớt tiến trình phụ, không mạng nền, không báo lỗi/thống kê, không hỏi khôi phục/mật khẩu
    "--no-first-run", "--disable-default-apps", "--disable-background-networking", "--disable-domain-reliability",
    "--disable-client-side-phishing-detection", "--disable-breakpad", "--disable-crash-reporter", "--no-pings",
    "--metrics-recording-only", "--disable-hang-monitor", "--disable-session-crashed-bubble",
    "--disable-save-password-bubble", "--disable-notifications", "--mute-audio",   # KHÔNG dùng --renderer-process-limit: in xong làm sập thẻ chờ
    "--disable-features=Translate,TranslateUI,MediaRouter,OptimizationHints,OptimizationGuideModelDownloading,"
    "AutofillServerCommunication,InterestFeedContentSuggestions,CalculateNativeWinOcclusion,"
    "IsolateOrigins,site-per-process"]

# Tuỳ chọn ghi vào hồ sơ Chromium CỦA BOT (chromium_profile, chromium_profile2) trước mỗi lần mở.
# Trình duyệt cá nhân của người dùng KHÔNG bị đụng tới.
PREFS = {
    "translate": {"enabled": False}, "translate_blocked_languages": ["vi", "en"],
    "credentials_enable_service": False, "credentials_enable_autosignin": False,
    "profile": {"password_manager_enabled": False, "exit_type": "Normal", "exited_cleanly": True,
                "default_content_setting_values": {"notifications": 2, "geolocation": 2, "media_stream_mic": 2,
                                                   "media_stream_camera": 2}},
    "autofill": {"profile_enabled": False, "credit_card_enabled": False},
    "browser": {"enable_spellchecking": False, "has_seen_welcome_page": True,
                "check_default_browser": False},
    "spellcheck": {"dictionaries": [], "use_spelling_service": False},
    "search": {"suggest_enabled": False}, "alternate_error_pages": {"enabled": False},
    "session": {"restore_on_startup": 5}, "download": {"prompt_for_download": False},
    "safebrowsing": {"enabled": False}, "net": {"network_prediction_options": 2},
}
LOCAL_STATE = {"background_mode": {"enabled": False},
               "hardware_acceleration_mode": {"enabled": False}, "user_experience_metrics": {"reporting_enabled": False}}
# Rác của trình duyệt (xoá được, KHÔNG đụng Cookies / Local Storage / IndexedDB -> giữ phiên đăng nhập Lastmile)
JUNK = ["Default/Cache", "Default/Code Cache", "Default/GPUCache", "Default/Service Worker/CacheStorage",
        "Default/Service Worker/ScriptCache", "Default/DawnGraphiteCache", "Default/DawnWebGPUCache",
        "GrShaderCache", "ShaderCache", "GraphiteDawnCache", "Crashpad/reports", "component_crx_cache",
        "BrowserMetrics", "Default/optimization_guide_hint_cache_store", "Default/optimization_guide_model_store",
        "optimization_guide_model_store", "Default/Shared Dictionary", "Default/blob_storage", "Snapshots"]


def _merge(dst, src):
    for k, v in src.items():
        if isinstance(v, dict) and isinstance(dst.get(k), dict):
            _merge(dst[k], v)
        else:
            dst[k] = v
    return dst


def _patch_json(path, values):
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        if not isinstance(d, dict):
            d = {}
    except (OSError, ValueError):
        d = {}
    _merge(d, values)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".ghnbot.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False)
    os.replace(tmp, path)


def tune_profile(worker):
    """Ghi tuỳ chọn tối ưu vào hồ sơ Chromium của luồng (gọi khi trình duyệt luồng đó đang TẮT)."""
    prof = PROFILES[worker]
    try:
        _patch_json(os.path.join(prof, "Default", "Preferences"), PREFS)
        _patch_json(os.path.join(prof, "Local State"), LOCAL_STATE)
        return True
    except Exception as e:
        log.debug("tune_profile %s: %s", worker, e)
        return False


def _dir_size(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            with contextlib.suppress(OSError):
                total += os.path.getsize(os.path.join(root, f))
    return total


def junk_mb(worker):
    prof = PROFILES[worker]
    return sum(_dir_size(os.path.join(prof, j)) for j in JUNK if os.path.isdir(os.path.join(prof, j))) // (1024 * 1024)


def clean_profile(worker):
    """Xoá rác của hồ sơ Chromium luồng này (trình duyệt luồng đó phải đang TẮT). -> số MB đã dọn."""
    prof, freed = PROFILES[worker], 0
    for j in JUNK:
        p = os.path.join(prof, j)
        if os.path.isdir(p):
            sz = _dir_size(p)
            shutil.rmtree(p, ignore_errors=True)
            freed += sz - (_dir_size(p) if os.path.isdir(p) else 0)
    return freed // (1024 * 1024)


def _win_file(worker):
    return os.path.join(PROFILES[worker], ".ghn_window.json")


def _window_args(worker):
    """Chỗ đặt cửa sổ treo: đúng chỗ và đúng DESKTOP (Win+Tab) người dùng để lần trước; lần đầu thì 2 luồng lệch nhau."""
    d = 60 * (worker - 1)
    first = {"left": d, "top": d, "width": 1380, "height": 860}
    b = dict(first)
    try:
        with open(_win_file(worker), encoding="utf-8") as f:
            b.update(json.load(f))
        if b["width"] < 500 or b["height"] < 400 or min(b["left"], b["top"]) < -5000:
            b.update(first)
    except (OSError, ValueError, TypeError, KeyError):
        b = dict(first)
    desk = str(b.get("desktop") or "")
    out = [f"--window-workspace={desk}"] if re.fullmatch(r"\{[0-9A-Fa-f-]{36}\}", desk) else []
    if b.get("windowState") == "maximized":
        return out + ["--start-maximized"]
    return out + ["--window-position=%d,%d" % (b["left"], b["top"]), "--window-size=%d,%d" % (b["width"], b["height"])]


async def _launch(mode, worker=1):
    """2.6.0: Chromium đóng kèm app, LUÔN có cửa sổ thật trên màn hình, chạy nguyên bản.
       mode: 'treo' = cửa sổ treo sẵn để làm lệnh, mỗi lệnh 1 thẻ; in thẳng không hỏi (--kiosk-printing)
             'hien' = cửa sổ riêng cho người dùng đăng nhập / cài máy in (hộp In hiện ra để chọn máy)"""
    await asyncio.to_thread(tune_profile, worker)        # 2.5.1: tuỳ chọn tối ưu (trình duyệt luồng này đang tắt)
    if mode == "hien":
        args = ["--window-position=0,0", "--window-size=1380,860", "--start-maximized"]
    else:
        args = _window_args(worker) + ["--kiosk-printing"]
    opts = {"headless": False, "no_viewport": True, "args": args + QUIET_ARGS}
    exe = config.chromium_exe()
    if exe:
        if not os.path.isfile(exe):
            raise RuntimeError("Thiếu Chromium đi kèm GHN-BOT (có thể bị phần mềm diệt virus xoá).\n"
                               "Hãy cài lại GHN-BOT bằng bộ cài mới nhất.")
        opts["executable_path"] = exe
    pw = await async_playwright().start()
    try:
        ctx = await pw.chromium.launch_persistent_context(PROFILES[worker], locale="vi-VN", **opts)
    except BaseException as e:
        with contextlib.suppress(Exception):
            await pw.stop()
        if not isinstance(e, Exception):
            raise
        log.error("Khong mo duoc Chromium: %s", e)
        raise RuntimeError("Không mở được Chromium của bot. Thử tắt hẳn GHN-BOT rồi mở lại; vẫn lỗi thì cài lại app.\n"
                           "Chi tiết: " + str(e).strip().splitlines()[0][:200])
    try:   # chặn công cụ theo dõi của trang (gửi dữ liệu liên tục làm bot phải chờ lâu)
        await ctx.route(S.BLOCK_URLS, lambda route: route.abort())
    except Exception:
        pass
    return pw, ctx


VERIFY_MINUTES = int(os.getenv("VERIFY_MINUTES", "15"))      # chờ người dùng tự xác minh tối đa bao nhiêu phút
ON_VERIFY = {"fn": None}     # bot.py gắn: async fn(luồng, "can" | "xong" | "het_gio", tên thẻ, đang mở sẵn?) -> nhắn quản trị viên


class LoginRequired(Exception):
    pass


class StepError(Exception):
    """user_error=True: lỗi do dữ liệu người gõ (sai mã NV...), không phải lỗi bot."""
    def __init__(self, msg, shot=None, user_error=False):
        super().__init__(msg)
        self.shot = shot
        self.user_error = user_error


class GHN:
    def __init__(self, mode="treo", worker=1):
        """mode 'treo': dùng cửa sổ Chromium treo sẵn của luồng; mỗi chức năng 1 thẻ cố định, dùng lại mãi.
        mode 'hien': mở cửa sổ riêng (đăng nhập, cài máy in), xong đóng."""
        self.mode = "hien" if mode == "hien" else "treo"
        self.worker = worker if worker in PROFILES else 1
        self.shared = self.mode == "treo"
        self.key, self.page, self._win, self.quiet, self._force = None, None, None, False, False
        self.private = False        # True: /dc, /sdt – không chụp ảnh lỗi, không gửi chữ trên trang
        self.step = "khởi động Chromium"
        self.final_clicked = False   # đã bấm nút cuối -> KHÔNG tự thử lại (tránh gán 2 lần)

    async def _wait_turn(self, w, sh, wq):
        """Chờ tới lượt dùng trình duyệt của luồng w; trả về khi ĐANG GIỮ khoá _LAUNCH[w].
        - Lệnh khác đang chạy ở chế độ khác -> chờ nó xong, không cắt ngang.
        - Xếp hàng công bằng: đã có lệnh chế độ khác đang chờ -> lệnh mới cùng chế độ cũng đứng sau."""
        while True:
            await _LAUNCH[w].acquire()
            other_busy = sh["ctx"] is not None and sh.get("mode") != self.mode and sh["active"] > 0
            other_waiting = not self._queued and any(n > 0 for m, n in wq.items() if m != self.mode)
            if not (other_busy or other_waiting):
                if self._queued:
                    wq[self.mode] = max(0, wq.get(self.mode, 0) - 1)
                    self._queued = False
                return
            if other_busy and not self._queued:
                wq[self.mode] = wq.get(self.mode, 0) + 1
                self._queued = True
            _LAUNCH[w].release()
            await asyncio.sleep(0.5)

    async def __aenter__(self):
        w = self.worker
        if self.shared:
            sh = _SHARED[w]
            wq = sh.setdefault("wait", {})   # số lệnh đang chờ đổi chế độ, theo từng chế độ
            self._queued = False
            try:
                await self._wait_turn(w, sh, wq)
            except BaseException:            # lệnh bị huỷ khi đang chờ -> trả chỗ trong hàng, không làm kẹt lệnh sau
                if self._queued:
                    wq[self.mode] = max(0, wq.get(self.mode, 0) - 1)
                raise
            try:                             # đang giữ khoá _LAUNCH[w] (kiểm tra + mở trình duyệt trong 1 vùng khoá)
                if sh["ctx"] is None or sh.get("mode") != self.mode:
                    await _open_shared(w, self.mode)
                self.ctx = sh["ctx"]
                try:
                    await _ensure_home(w)
                    await self.use("lm")
                except Exception:        # trình duyệt cũ đã chết -> mở lại
                    await _open_shared(w, self.mode)
                    self.ctx = sh["ctx"]
                    await self.use("lm")
                sh["active"] += 1            # số lệnh đang dùng trình duyệt của luồng này
                self._counted = True
            finally:
                _LAUNCH[w].release()
        else:                        # không dùng chung: đóng bản chung của luồng này (profile chỉ mở được 1 lần)
            async with _LAUNCH[w]:   # 2.5.1: giữ khoá + đánh dấu "đang mở cho người dùng" TRƯỚC khi mở -> vòng dọn
                await close_shared(w)                # tiến trình sót không tắt nhầm cửa sổ đăng nhập đang mở
                await _kill_orphans(w)
                SHOWING_W[w] = SHOWING_W.get(w, 0) + 1
                self._showing_w = True
            try:
                self.pw, self.ctx = await _launch(self.mode, w)
                self.page = self.ctx.pages[0] if self.ctx.pages else await self.ctx.new_page()
            except BaseException:
                self._showing_w = False
                SHOWING_W[w] = max(0, SHOWING_W.get(w, 0) - 1)
                raise
        self.page.set_default_timeout(int(15000 * speed()[0]))
        return self

    # ---------- thẻ cố định theo chức năng ----------
    async def use(self, key):
        """Chuyển sang thẻ cố định của chức năng `key` (chưa có / bị đóng / bị sập thì tạo lại thẻ đó)."""
        if not self.shared:
            return
        sh = _SHARED[self.worker]
        pg = sh["fixed"].get(key)
        if pg is None or pg.is_closed() or pg in sh["crash"]:
            if pg is not None and not pg.is_closed():
                with contextlib.suppress(Exception):
                    await pg.close()
            pg = await new_tab_behind(self.worker)
            pg.ghn_net = _Net(pg)
            pg.on("popup", lambda x: sh["tabs"].add(x))          # thẻ do trang tự mở (phiếu in…): xong là đóng
            pg.on("crash", lambda *_: sh["crash"].add(pg))
            sh["fixed"][key] = pg
        self.key, self.page, self._win = key, pg, None
        pg.set_default_timeout(int(15000 * speed()[0]))
        await self._fit_window()
        if await asyncio.to_thread(self._user_is_watching):      # đang nhìn cửa sổ bot -> cho thấy thẻ đang làm
            with contextlib.suppress(Exception):
                await pg.bring_to_front()

    def _user_is_watching(self):
        """Cửa sổ đang dùng trên máy chính là cửa sổ bot? Không phải thì bot làm ở thẻ phía sau, không giành bàn phím."""
        try:
            import procs
            return procs.foreground_pid() in procs.profile_pids([PROFILES[self.worker]])
        except Exception:
            return False

    @property
    def net(self):
        return self.page.ghn_net

    async def _route(self, url):
        """Đổi trang NGAY TRONG ứng dụng Lastmile (như bấm menu của trang), không tải lại cả trang web."""
        await self.page.evaluate("""u => { history.pushState(null, '', u);
            dispatchEvent(new PopStateEvent('popstate', {state: null})); }""", url)

    async def _clean(self):
        """Dọn hộp thoại / thông báo còn sót của lệnh trước, để không đọc nhầm kết quả cũ. -> True nếu đã sạch."""
        await self.close_modals()
        left = self.page.locator(".ant-message-notice:visible, .ant-notification-notice:visible, .ant-modal-wrap:visible")
        for i in range(16):
            if not await left.count():
                return not S.ASSIGN_DONE_RE.search(await self.page.inner_text("body"))
            if i in (1, 8):
                x = self.page.locator(".ant-notification-notice-close:visible, .ant-modal-close:visible")
                if await x.count():
                    with contextlib.suppress(Exception):
                        await x.last.click(timeout=1500)
            await asyncio.sleep(0.4)
        return False

    async def _menu_assign(self):
        """Bấm menu trái 'Gán đơn vào chuyến' như người dùng. -> False nếu không bấm được (nơi gọi tự chuyển mục)."""
        with contextlib.suppress(Exception):
            menu = self.page.locator("[class*=menu], nav, aside, #menu")
            item = menu.get_by_text(S.MENU_ASSIGN).last
            if not (await item.count() and await item.is_visible()):
                await menu.get_by_text(S.MENU_TRIP).first.click(timeout=2000)       # nhóm 'Chuyến đi' đang thu gọn
                await item.wait_for(state="visible", timeout=2000)
            await item.click(timeout=3000)
            return True
        return False

    async def my_kho(self):
        """Mã bưu cục đang chọn ở đầu trang Lastmile ("21590000 - (CTH) Cái Khế" -> "21590000"); "" nếu chưa biết."""
        sh = _SHARED[self.worker]
        pg = sh["fixed"].get("lm") if self.shared else self.page
        with contextlib.suppress(Exception):
            if pg and not pg.is_closed() and "/lastmile" in pg.url:
                k = await pg.evaluate("""() => { for (const e of document.querySelectorAll('[class*="select"]')) {
                    const m = /^\\s*(\\d{8})\\s*-/.exec(e.getAttribute('title') || e.textContent || ''); if (m) return m[1]; }
                    return ''; }""")
                sh["kho"] = k or sh.get("kho", "")
        return sh.get("kho", "")

    async def _switch(self, url, ready, leave, enter=None):
        """Mở `url` ngay trong thẻ đang treo, với dữ liệu MỚI. Chỉ trả True khi chắc chắn: trang cũ đã gỡ xuống,
        trang mới đã hiện, và đã có dữ liệu tải về sau khi chuyển. Không chắc -> False (nơi gọi tải lại trang như cũ)."""
        if not self.shared or not self.page.url.startswith(S.BASE + "/lastmile"):
            return False
        try:
            if await self.on_verify_page() or await self.page.locator(S.RELOAD_MODAL + ":visible").count():
                return False
            if not await self._clean():
                return False
            path = lambda u: u.split("?")[0].split("#")[0]
            if await ready.is_visible() or path(self.page.url) == path(url):     # đang ở chính trang này -> ra rồi vào lại
                await leave()
                await ready.wait_for(state="hidden", timeout=5000)
            n = self.net.done
            if not (enter and await enter()):
                await self._route(url)
            try:
                await ready.wait_for(state="visible", timeout=4000)
            except PWTimeout:                                    # bấm menu mà trang chưa đổi -> bảo trang tự chuyển mục
                await self._route(url)
                await ready.wait_for(state="visible", timeout=8000)
            if not await self.net.new_data(n):
                log.info("Luong %s the %s: khong thay du lieu moi -> tai lai trang", self.worker, self.key)
                return False
            return url.split("?")[0] in self.page.url
        except Exception as e:
            log.info("Luong %s the %s: chuyen trong trang khong duoc (%s) -> tai lai trang", self.worker, self.key,
                     str(e).splitlines()[0][:100])
            return False

    async def after_error(self):
        """Lệnh lỗi: có phải do xác minh không? Trang xác minh, hoặc dữ liệu bên trong trang bị chặn -> tải lại đúng
        thẻ đó để trang xác minh hiện ra, rồi chờ người dùng tự bấm."""
        if await self.wait_verify() or not self.shared or not self.net.blocked:
            return
        self.net.blocked = False
        with contextlib.suppress(PWTimeout):
            await self.page.reload(wait_until="domcontentloaded")
        await self.wait_verify()

    async def warm(self, key):
        """Mở sẵn trang của thẻ `key` (lúc rảnh). LoginRequired nếu chưa đăng nhập."""
        await self.use(key)
        if key in ("rd", "dc", "ck"):
            url = {"dc": S.DC_URL.split("?")[0], "ck": S.BULKY_URL, "rd": S.PKG_SEARCH_URL}[key]
            if key == "rd":
                with contextlib.suppress(OSError):
                    pkg = open(RD_CACHE, encoding="utf-8").read().strip()
                    url = S.UNPACK_URL.format(pkg) if pkg else url
            await self.go(url)
            await asyncio.sleep(1)
            if "login" in self.page.url.lower():
                raise LoginRequired()
        else:
            await self.open_assign()
            await self.my_kho()

    async def _cdp(self):
        """Kênh điều khiển cửa sổ của thẻ hiện tại – giữ 1 kênh cho mỗi thẻ (thẻ treo lâu dài, không mở chồng)."""
        box = _SHARED[self.worker]["cdp"] if self.shared else self.__dict__.setdefault("_own_cdp", {})
        for old in [p for p in box if p.is_closed()]:
            box.pop(old, None)
        if self.page not in box:
            box[self.page] = await self.ctx.new_cdp_session(self.page)
        return box[self.page]

    async def _bounds(self, bounds):
        cdp = await self._cdp()
        if self._win is None:
            self._win = (await cdp.send("Browser.getWindowForTarget"))["windowId"]
        await cdp.send("Browser.setWindowBounds", {"windowId": self._win, "bounds": bounds})

    async def _fit_window(self):
        """Nhớ chỗ người dùng đặt cửa sổ. Bị thu nhỏ -> mở lại (thu nhỏ thì Chromium ngừng vẽ, trang đứng).
        Cửa sổ kéo quá bé -> cho trang khổ 1600×900 để Lastmile không đổi bố cục làm bot không thấy nút."""
        with contextlib.suppress(Exception):
            cdp = await self._cdp()
            win = await cdp.send("Browser.getWindowForTarget")
            self._win, b = win["windowId"], win["bounds"]
            if b.get("windowState") == "minimized":
                import procs
                if not await asyncio.to_thread(lambda: procs.restore_quiet(procs.profile_pids([PROFILES[self.worker]]))):
                    await self._bounds({"windowState": "normal"})
                await asyncio.sleep(0.3)
            else:
                sh = _SHARED[self.worker]
                if time.time() - sh.get("desk_t", 0) > 60:           # bot đang ở desktop nào (Win+Tab) – xem 1 phút/lần
                    import procs
                    sh["desk_t"] = time.time()
                    sh["desk"] = await asyncio.to_thread(
                        lambda: procs.desktop_of(procs.profile_pids([PROFILES[self.worker]]))) or sh.get("desk", "")
                b["desktop"] = sh.get("desk", "")
                with open(_win_file(self.worker), "w", encoding="utf-8") as f:
                    json.dump(b, f)
            small = b.get("windowState") == "normal" and (b["width"] < 1220 or b["height"] < 690)
            if not small and getattr(self.page, "ghn_small", False):
                await cdp.send("Emulation.clearDeviceMetricsOverride")
            self.page.ghn_small = small
            if small:
                await cdp.send("Emulation.setDeviceMetricsOverride",
                               {"width": 1600, "height": 900, "deviceScaleFactor": 0, "mobile": False})

    async def __aexit__(self, *a):
        if getattr(self, "_showing_w", False):
            self._showing_w = False
            SHOWING_W[self.worker] = max(0, SHOWING_W.get(self.worker, 0) - 1)
        if self.shared:
            _SHARED[self.worker]["last"] = time.time()
            w, sh = self.worker, _SHARED[self.worker]
            for pg in list(sh["tabs"]):          # chỉ đóng thẻ phụ trang tự bật ra (phiếu in…); thẻ chức năng ở lại
                with contextlib.suppress(Exception):
                    await pg.close()
                sh["tabs"].discard(pg)
            for key, pg in sh["fixed"].items():  # ghi tên chức năng lên thẻ cho dễ nhìn
                with contextlib.suppress(Exception):
                    if not pg.is_closed() and not pg.url.startswith("about:"):
                        await pg.evaluate("""t => { if (!window._cf_chl_opt && !document.title.startsWith('['))
                            document.title = '[' + t + '] ' + document.title; }""", TABS[key][0])
            if getattr(self, "_counted", False):
                self._counted = False
                async with _LAUNCH[w]:
                    sh["active"] = max(0, sh["active"] - 1)
                    sh["last"] = time.time()
            return
        try:
            await self.ctx.close()
        finally:
            await self.pw.stop()

    # ---------- tiện ích ----------
    async def shot(self, tag):
        if self.private:                       # trang đang có thể lộ SĐT / địa chỉ khách -> không chụp
            return None
        p = os.path.join(SHOTS, f"{time.strftime('%Y%m%d_%H%M%S')}_{tag}.png")
        try:
            await self.page.screenshot(path=p, timeout=8000)
            return p
        except Exception:
            pass
        if not self.shared:
            return None
        try:   # cửa sổ bị thu nhỏ thì không chụp được: mở lại rồi chụp
            await self._fit_window()
            await self.page.screenshot(path=p, timeout=8000)
            return p
        except Exception:
            return None

    # ---------- trang xác minh (Cloudflare): bot CHỈ nhận ra, dừng lại và chờ người dùng tự bấm ----------
    async def on_verify_page(self):
        """Trang hiện tại là trang xác minh 'không phải robot'? (chỉ đọc, không bấm / không sửa gì trên trang)"""
        return bool(await self.page.evaluate("""() => !!(window._cf_chl_opt || document.querySelector(
            '#challenge-form, #challenge-running, #challenge-stage, #challenge-error-text') ||
            /^(just a moment|attention required)/i.test(document.title))"""))

    async def wait_verify(self):
        """Đang ở trang xác minh -> giữ nguyên thẻ, KHÔNG bấm, KHÔNG tải lại; nhắn quản trị viên và chờ người dùng
        tự xác minh trên máy. -> True nếu đã từng phải chờ, False nếu không có trang xác minh."""
        try:
            if not await self.on_verify_page():
                return False
        except Exception:
            return False
        step, told, clear, end = self.step, False, 0, time.time() + VERIFY_MINUTES * 60
        self.at("chờ người dùng tự xác minh trên cửa sổ Chromium")
        t0 = time.time()

        async def tell(what):
            if ON_VERIFY["fn"]:
                with contextlib.suppress(Exception):
                    await ON_VERIFY["fn"](self.worker, what, TABS[self.key][0] if self.key else "", self.quiet)
        while time.time() < end:
            if self.page.is_closed():
                raise StepError("Thẻ xác minh đã bị đóng khi chưa xác minh xong. Gõ lại lệnh để mở lại.", user_error=True)
            try:
                clear = 0 if await self.on_verify_page() else clear + 1
            except Exception:                        # trang đang chuyển -> xem lại ở lượt sau
                clear = 0
            if clear >= 2:                           # 2 lượt liền không còn trang xác minh
                if told:
                    log.info("Luong %s: nguoi dung da xac minh xong", self.worker)
                    await tell("xong")
                self.at(step)
                return True
            if not told and time.time() - t0 > 8:    # có trang tự qua sau vài giây -> chỉ nhắn khi thật sự cần người
                told = True
                log.warning("Luong %s: trang xac minh, cho nguoi dung", self.worker)
                if not self.shared or await asyncio.to_thread(self._user_is_watching):   # không kéo người dùng khỏi việc đang làm
                    with contextlib.suppress(Exception):
                        await self.page.bring_to_front()
                await tell("can")
            await asyncio.sleep(1.5)
        await tell("het_gio")
        raise StepError(f"Lastmile đòi xác minh, chờ {VERIFY_MINUTES} phút chưa có ai bấm. "
                        "Xác minh trên máy tính rồi gõ lại lệnh.", user_error=True)

    async def go(self, url):
        """Mở địa chỉ; gặp trang xác minh thì chờ người dùng làm xong rồi mới đi tiếp."""
        await self.page.goto(url, wait_until="domcontentloaded")
        if await self.wait_verify() and self.page.url.split("?")[0] != url.split("?")[0] and "/login" not in self.page.url:
            await self.page.goto(url, wait_until="domcontentloaded")      # xác minh xong bị đưa về trang khác

    async def settle(self, timeout=15):
        """Chờ trang tải xong mạng (không còn yêu cầu đang gửi), rồi nghỉ thêm theo TOC_DO."""
        f, pause = speed()
        timeout = min(timeout, 6)          # không chờ quá lâu: trang có thể không bao giờ "im" hẳn
        try:
            await self.page.wait_for_load_state("networkidle", timeout=timeout * 1000 * f)
        except Exception:
            pass
        await asyncio.sleep(pause)

    async def collect_msgs(self, secs=3):
        """Gom thông báo (toast/hộp lỗi) của Lastmile; có thông báo và mạng đã xong thì dừng."""
        secs *= speed()[0]
        seen, end, t0, last_new = [], time.time() + secs, time.time(), 0.0
        while time.time() < end:
            if seen and time.time() - last_new > 1.2 and time.time() - t0 > 2.0:
                break
            try:
                for t in await self.page.locator(S.TOAST).all_inner_texts():
                    t = " ".join(t.split())
                    if t and t not in seen:
                        seen.append(t)
                        last_new = time.time()
            except Exception:
                pass
            await asyncio.sleep(0.2)
        return seen

    async def wait_result(self, secs=12, url0=None, errs0=()):
        """Chờ KẾT QUẢ sau khi bấm nút cuối: có thông báo/lỗi (ổn định 1s) hoặc trang chuyển -> đi tiếp ngay.
        Hộp xác nhận hiện ra giữa chừng -> tự bấm. -> (danh sách thông báo, chữ hộp xác nhận)"""
        f = speed()[0]
        seen, confirm, t0, last = [], None, time.time(), 0.0
        modal = self.page.locator(S.MODAL).filter(has=self.page.get_by_role("button", name=S.BTN_CONFIRM))
        while time.time() - t0 < secs * f:
            try:
                if confirm is None and await modal.count() and await modal.last.is_visible():
                    confirm = " ".join((await modal.last.inner_text()).split())
                    await modal.last.get_by_role("button", name=S.BTN_CONFIRM).last.click()
                    last = time.time()
                new = [" ".join(t.split()) for t in await self.page.locator(S.TOAST).all_inner_texts()]
                new += [e for e in await self.page_errors() if e not in errs0]
                for t in new:
                    if t and t not in seen:
                        seen.append(t)
                        last = time.time()
            except Exception:
                pass
            if seen and time.time() - last > 1.0:
                break
            if url0 and self.page.url != url0 and time.time() - t0 > 1.5 and time.time() - last > 1.0:
                break
            await asyncio.sleep(0.2)
        return seen, confirm

    async def confirm_modal(self, timeout=2.5):
        """Nếu hiện hộp xác nhận (Gán đơn / Xác nhận / Đồng ý / OK) thì bấm. Trả về chữ trong hộp."""
        modal = self.page.locator(S.MODAL).filter(has=self.page.get_by_role("button", name=S.BTN_CONFIRM))
        try:
            await modal.last.wait_for(state="visible", timeout=timeout * 1000)
        except PWTimeout:
            return None
        text = " ".join((await modal.last.inner_text()).split())
        await modal.last.get_by_role("button", name=S.BTN_CONFIRM).last.click()
        return text

    async def close_modals(self):
        """Bấm Đóng mọi hộp còn mở (sau khi đã đọc kết quả)."""
        for _ in range(3):
            btn = self.page.locator(S.MODAL).get_by_role("button", name=S.BTN_CLOSE_TEXT)
            try:
                if await btn.count() and await btn.last.is_visible():
                    await btn.last.click()
                    await asyncio.sleep(0.2)
                    continue
            except Exception:
                pass
            break

    async def fail(self, msg, tag="loi", user_error=False):
        raise StepError(msg, await self.shot(tag), user_error)

    async def click_first(self, options, err):
        """Thử lần lượt nhiều cách tìm 1 nút; cách nào thấy thì bấm."""
        for _ in range(int(10 * speed()[0]) + 1):   # chờ tối đa ~5 giây (x hệ số TOC_DO)
            for label, loc in options:
                try:
                    if await loc.count() and await loc.first.is_visible():
                        await loc.first.click()
                        self.step += f" [{label}]"
                        return
                except Exception:
                    pass
            await asyncio.sleep(0.5)
        await self.fail(err, "khong_thay_nut")

    def at(self, step):
        self.step = step

    async def diagnose(self):
        """Kiểm tra từng vị trí trong ghn_sel.py có tìm thấy trên trang hiện tại không."""
        p, checks = self.page, []
        for name in [n for n in dir(S) if n.isupper()]:
            v = getattr(S, name)
            try:
                if name.startswith("TAB") or name.endswith("_TITLE"):
                    n = await p.get_by_text(v).count()
                elif name.startswith("BTN"):
                    n = await p.get_by_role("button", name=v).count()
                elif isinstance(v, str) and not v.startswith(("http", "xpath")) and "{" not in v \
                        and name not in ("BASE", "ASSIGN_URL"):
                    n = await p.locator(v).count()
                else:
                    continue
                checks.append(f"{'✔' if n else '✘'} {name} ({n})")
            except Exception as e:
                checks.append(f"? {name} ({type(e).__name__})")
        try:
            text = " ".join((await p.inner_text("body", timeout=3000)).split())[:700]
        except Exception:
            text = "(không đọc được)"
        if self.private:
            text = "(đã ẩn – trang có thông tin khách)"
        return {"url": p.url, "checks": checks, "text": text}

    # ---------- các bước ----------
    async def open_assign(self, tab=None):
        self.at("mở trang Gán đơn")
        url = S.ASSIGN_URL + (f"?status=&tab={tab}" if tab else "")
        ready = self.page.get_by_text(S.TAB_ADD_FAST).first

        async def leave():
            await self.page.get_by_text(S.MENU_PRINT).first.click(timeout=4000)
            await self.page.locator(S.PRINT_TEXTAREA).first.wait_for(timeout=5000)
        if not self._force and await self._switch(url, ready, leave, self._menu_assign):
            return
        await self.go(url)
        await self.settle(20)
        try:
            await self.page.get_by_text(S.TAB_ADD_FAST).first.wait_for(timeout=25000)
        except PWTimeout:
            if await self.wait_verify():             # trang xác minh hiện ra muộn
                return await self.open_assign(tab)
            if "/lastmile" not in self.page.url:
                raise LoginRequired()
            await self.fail("Không tải được trang Gán đơn", "tai_trang")

    async def is_logged_in(self):
        try:
            await self.open_assign()
            return True
        except (LoginRequired, StepError):
            return False

    async def click_assign_button(self):
        self.at("bấm nút Gán đơn")
        btn = self.page.get_by_role("button", name=S.BTN_ASSIGN)
        if not await btn.count():
            btn = self.page.locator("button", has_text=S.BTN_ASSIGN)
        try:
            await btn.first.wait_for(state="visible", timeout=8000)
            if await btn.first.is_disabled():
                return False
            await btn.first.click()
            await self.settle(10)
            await self.page.locator(S.PARTNER_GHN).wait_for(timeout=15000)
            return True
        except PWTimeout:
            return False

    async def pick_driver_and_finish(self, nv):
        """Chọn Giao hàng nhanh -> tìm CBĐP -> bấm Tạo/Thêm vào chuyến đi."""
        p = self.page
        self.at("chọn đối tác Giao hàng nhanh")
        await p.locator(S.PARTNER_GHN).click()
        self.at("đọc danh sách CBĐP")
        await self.read_driver_trips()
        self.at(f"tìm nhân viên {nv} trong ô Tìm kiếm CBĐP")
        box = p.locator(S.DRIVER_SEARCH)
        await box.fill(nv)
        await box.press("Enter")
        await self.settle(8)
        name_el = p.locator(S.DRIVER_NAME, has_text=re.compile(rf"^\s*{nv}\s*-"))
        try:
            await name_el.first.wait_for(timeout=10000)
        except PWTimeout:
            await self.fail(f"Không tìm thấy nhân viên {nv} trong danh sách CBĐP", "khong_thay_nv", True)
        full_name = " ".join((await name_el.first.inner_text()).split())
        card = name_el.first.locator(S.DRIVER_CARD_XPATH)
        status = ""
        try:
            status = (await card.locator("i").first.inner_text(timeout=2000)).strip()
        except Exception:
            pass
        self.at(f"bấm chọn thẻ nhân viên {full_name}")
        await card.click()
        self.at("tìm nút Tạo chuyến đi / Thêm vào chuyến đi")
        final = p.get_by_role("button", name=S.BTN_FINAL)
        try:
            await final.first.wait_for(state="visible", timeout=8000)
        except PWTimeout:
            await self.fail("Không thấy nút 'Tạo chuyến đi / Thêm vào chuyến đi'", "khong_thay_nut")
        btn_text = (await final.first.inner_text()).strip()
        url_before = p.url
        errs_before = await self.page_errors()
        self.at(f"bấm nút '{btn_text}' và chờ kết quả")
        self.final_clicked = True
        await final.first.click()
        msgs, confirm = await self.wait_result(15, url_before, errs_before)
        if confirm:
            msgs.insert(0, "Đã xác nhận: " + confirm[:150])
        low = " ".join(msgs).lower()
        failed = any(w in low for w in ("lỗi", "thất bại", "không thể", "không được")) or \
            any(S.ERR_LINE_RE.search(x) for x in msgs)
        if failed:
            ok = False
        elif "thành công" in low or p.url != url_before:
            ok = True
        else:
            ok = None  # không rõ
        shot = None if ok else await self.shot(f"loi_gan_{nv}")   # chỉ lưu ảnh khi không thành công
        await self.close_modals()
        return {"name": full_name, "status": status, "button": btn_text,
                "msgs": msgs, "ok": ok, "shot": shot}

    async def read_error_table(self):
        """Đọc bảng lỗi: mỗi dòng 'MÃ | Loại | Lý do'."""
        out = []
        try:
            for r in await self.page.locator(S.ERROR_ROWS).all():
                cells = [" ".join(c.split()) for c in await r.locator("td").all_inner_texts()]
                cells = [c for c in cells if c]
                if cells:
                    out.append(" | ".join(cells))
        except Exception:
            pass
        return out

    async def read_driver_trips(self):
        """Đọc mã chuyến đi nằm dưới tên các nhân viên 'Đang chạy'."""
        try:
            await self.page.locator(S.DRIVER_NAME).first.wait_for(timeout=3000)
            pairs = await self.page.locator(S.DRIVER_TRIP_LINK).evaluate_all(
                """els => els.map(a => { const c = a.closest('[class*="_itemDriver__info_"]');
                   const n = c && c.querySelector('p'); return [a.textContent.trim(), n ? n.textContent.trim() : '']; })""")
            for trip, name in pairs:
                if trip and name:
                    TRIP_OWNER[trip] = " ".join(name.split())
        except Exception:
            pass

    @on_tab("lm")
    async def trip_owner(self, trip):
        """Tìm nhân viên đang giữ chuyến đi. Ưu tiên danh sách CBĐP, không có thì mở trang chuyến."""
        if trip in TRIP_OWNER:
            return TRIP_OWNER[trip]
        try:
            url = S.TRIP_URL.format(trip)
            if await self._switch(S.ASSIGN_URL, self.page.get_by_text(S.TAB_ADD_FAST).first, lambda: asyncio.sleep(0)):
                n = self.net.done
                await self._route(url)
                if not await self.net.new_data(n) or trip not in (await self.page.inner_text("body")).upper():
                    await self.go(url)
            else:
                await self.go(url)
            await asyncio.sleep(3)
            m = OWNER_RE.search(await self.page.inner_text("body"))
            if m:
                TRIP_OWNER[trip] = " ".join(m.group(1).split())
                return TRIP_OWNER[trip]
        except Exception:
            pass
        return None

    async def resolve_owners(self, msgs):
        out = {}
        for t in dict.fromkeys(S.TRIP_RE.findall(" ".join(msgs))):
            out[t] = await self.trip_owner(t)
        return out

    async def page_errors(self):
        """Các dòng lỗi dạng '#10024 - …' đang hiện trên trang."""
        try:
            return set(" ".join(x.split()) for x in S.ERR_LINE_RE.findall(await self.page.inner_text("body")))
        except Exception:
            return set()

    async def added_count(self):
        try:
            return await self.page.locator(S.ADDED_ROWS).count()
        except Exception:
            return 0

    async def unselect_old(self):
        """Lastmile giữ các đơn ĐÃ CHỌN từ lần trước -> bấm 'Bỏ chọn' rồi 'Đồng ý'."""
        btn = self.page.get_by_role("button", name=S.BTN_UNSELECT)
        try:
            if not (await btn.count() and await btn.first.is_visible() and not await btn.first.is_disabled()):
                return 0
        except Exception:
            return 0
        self.at("bỏ chọn các đơn cũ đang được chọn sẵn")
        await btn.first.click()
        await self.confirm_modal(4)        # hộp xác nhận -> "Đồng ý"
        await self.settle(5)
        return 1

    async def clear_added_list(self):
        """Xoá các đơn CŨ còn sót trong 'Danh sách đơn thêm bằng mã' (lần gán trước bị lỗi)."""
        n = await self.added_count()
        if not n:
            return 0
        self.at(f"xoá {n} đơn cũ còn sót trong Danh sách đơn thêm bằng mã")
        p = self.page
        clear_all = p.get_by_role("button", name=S.BTN_CLEAR_ALL)
        if await clear_all.count():
            await clear_all.last.click()
            await self.confirm_modal(2)
            await self.settle(8)
        for _ in range(n + 3):              # không có nút xoá hết -> xoá từng dòng
            if not await self.added_count():
                break
            row = p.locator(S.ADDED_ROWS).first
            btn = row.get_by_role("button", name=S.BTN_ROW_DELETE)
            if not await btn.count():
                btn = row.locator("button")
            if not await btn.count():
                break
            await btn.last.click()
            await self.confirm_modal(1.5)
            await self.settle(5)
        left = await self.added_count()
        if left:
            await self.fail(f"Trong 'Danh sách đơn thêm bằng mã' còn {left} đơn CŨ mà bot không xoá được. "
                            "Bot dừng để tránh gán nhầm – vui lòng xoá tay trên Lastmile rồi gõ lại.", "ds_cu")
        return n

    @on_tab("lm")
    async def assign_codes(self, codes, nv):
        """Lệnh /g: thêm mã đơn -> Gán đơn -> chọn tài xế."""
        p = self.page
        await self.open_assign("ADD_FAST")
        self.at("mở tab Thêm bằng mã đơn hàng")
        await p.get_by_text(S.TAB_ADD_FAST).first.click()
        panel = p.locator(S.PANEL_ADD_FAST)
        ta = panel.locator(S.CODES_TEXTAREA)
        await ta.wait_for()
        await self.settle(8)
        cleared = await self.unselect_old()
        cleared += await self.clear_added_list()
        self.at("dán mã đơn vào ô nhập")
        await ta.fill("\n".join(codes))
        self.at("bấm nút + Thêm")
        await self.click_first([
            ("nút trong tab", panel.get_by_role("button", name=S.BTN_ADD)),
            ("button có chữ Thêm", panel.locator("button", has_text=S.BTN_ADD_TEXT)),
            ("nút trên cả trang", p.get_by_role("button", name=S.BTN_ADD)),
            ("chữ Thêm trong tab", panel.get_by_text(S.BTN_ADD_TEXT)),
        ], "Không tìm thấy nút + Thêm dưới ô dán mã")
        add_msgs = await self.collect_msgs(8)        # dừng ngay khi đã có thông báo "Thêm thành công…"
        self.at("đọc bảng Danh sách mã đơn hàng lỗi")
        add_msgs += await self.read_error_table()
        m_ok = next((S.ADDED_OK_RE.search(x) for x in add_msgs if S.ADDED_OK_RE.search(x)), None)
        expect = int(m_ok.group(1)) if m_ok else None      # số đơn Lastmile xác nhận vừa thêm
        in_list = await self.added_count()
        if in_list > len(codes):            # an toàn: danh sách có nhiều đơn hơn số mã vừa gửi
            await self.fail(f"Danh sách chờ gán có {in_list} đơn nhưng lệnh chỉ có {len(codes)} mã. "
                            "Bot dừng, KHÔNG gán, để tránh gán nhầm đơn cũ.", "ds_thua")
        if not await self.click_assign_button():
            shot = await self.shot("khong_gan_duoc")
            return {"added": 0, "add_msgs": add_msgs, "ok": False, "shot": shot, "name": nv,
                    "owners": await self.resolve_owners(add_msgs), "cleared": cleared}
        cnt = S.ORDER_COUNT.findall(await p.inner_text("body"))
        added = int(cnt[0]) if cnt else (expect or in_list)
        if added > len(codes) or (expect is not None and added != expect):   # kiểm tra trước khi chọn tài xế
            await self.fail(f"Trang gán đơn đang chọn {added} đơn nhưng lệnh vừa thêm "
                            f"{expect if expect is not None else len(codes)} đơn (còn đơn cũ chọn sẵn). "
                            "Bot dừng, KHÔNG gán.", "ds_thua")
        res = await self.pick_driver_and_finish(nv)
        res.update(added=added, add_msgs=add_msgs, cleared=cleared,
                   owners=await self.resolve_owners(add_msgs + res["msgs"]))
        return res

    @on_tab("lm")
    async def list_scanned(self):
        """Đọc tab 'Tài xế đã quét' -> [(nv, tên, số đơn)]."""
        await self.open_assign("SCANNED_BY_EMPLOYEE")
        self.at("đọc tab Tài xế đã quét")
        tab = self.page.get_by_text(S.TAB_SCANNED).first
        await tab.click()
        items = self.page.locator(S.PANEL_SCANNED).locator(S.SCANNED_ITEM)
        t0 = time.time()
        while time.time() - t0 < 10:         # chờ dữ liệu tải về (tab có thể hiện "(0)" lúc đang tải)
            if await items.count():
                break
            m = re.search(r"\((\d+)\)", await tab.inner_text())
            if m and m.group(1) == "0" and time.time() - t0 > 4:
                return []
            await asyncio.sleep(0.4)
        else:
            return []
        out = []
        for t in await self.page.locator(S.PANEL_SCANNED).locator(S.SCANNED_ITEM).all_inner_texts():
            m = re.search(r"(\d{6,8})\s*-\s*(.+?)\s*\((\d+)\s*đơn", " ".join(t.split()))
            if m and int(m.group(3)) > 0:
                out.append((m.group(1), m.group(2), int(m.group(3))))
        return out

    @on_tab("lm")
    async def _assign_scanned_once(self, nv):
        """Một lượt /gd (luồng thật): chọn tài xế -> nút Gán đơn góc dưới -> hộp 'Gán đơn vào chuyến'
        -> bấm Gán đơn -> đọc kết quả -> Đóng -> kiểm tra tài xế đã hết đơn trong tab."""
        p = self.page
        self.at(f"chọn tài xế {nv} trong tab Tài xế đã quét")
        # chọn ĐÚNG tài xế và chờ danh sách bên phải đổi sang đơn của nv (không dùng nhầm tài xế đang chọn sẵn)
        if not await self.open_driver(nv, reload=True):
            await self.fail(f"Không thấy tài xế {nv} trong tab Tài xế đã quét", "gd_khong_thay")
        self.at("bấm nút Gán đơn ở góc dưới")
        await self.click_first([
            ("nút Gán đơn", p.get_by_role("button", name=S.BTN_ASSIGN)),
            ("button có chữ Gán đơn", p.locator("button", has_text=S.BTN_ASSIGN)),
        ], "Không thấy nút Gán đơn ở góc dưới")
        self.at("chờ hộp xác nhận 'Gán đơn vào chuyến'")
        modal = p.locator(S.MODAL).filter(has_text=S.MODAL_ASSIGN_TITLE)
        try:
            await modal.last.wait_for(state="visible", timeout=8000)
        except PWTimeout:
            await self.fail("Không thấy hộp xác nhận 'Gán đơn vào chuyến'", "gd_khong_hop")
        name, status = nv, ""
        try:
            name = " ".join((await modal.last.locator(S.MODAL_EMP_NAME).first.inner_text(timeout=2000)).split())
            status = " ".join((await modal.last.locator(S.MODAL_EMP_STATUS).first.inner_text(timeout=1000)).split())
        except Exception:
            pass
        if not re.search(rf"(?<!\d){nv}(?!\d)", name + " " + await modal.last.inner_text()):
            # hộp xác nhận KHÔNG phải của tài xế này -> tuyệt đối không bấm Gán đơn
            await self.close_modals()
            await self.fail(f"Hộp 'Gán đơn vào chuyến' đang là của {name}, không phải {nv} – đã huỷ, chưa gán đơn nào",
                            "gd_sai_tai_xe")
        self.at("bấm Gán đơn trong hộp xác nhận")
        self.final_clicked = True
        errs_before = await self.page_errors()
        confirm_btn = modal.last.get_by_role("button", name=S.BTN_CONFIRM).last
        await confirm_btn.wait_for(state="visible")
        await asyncio.sleep(0.3)
        await confirm_btn.click()
        self.at("chờ hộp 'Thông báo' kết quả của Lastmile (không giới hạn theo giờ cố định)")
        notice_text, msgs, kind = await self.wait_notice(errs_before)
        added = None
        m = S.ASSIGN_DONE_RE.search(notice_text or "")
        if m:
            added = int(m.group(1))
        elif notice_text:
            msgs.insert(0, notice_text)
        if kind == "loi":
            added = 0
        await self.close_modals()
        return {"name": name, "status": status, "added": added, "msgs": msgs, "notice": bool(notice_text)}

    async def _handle_warn_modal(self, msgs):
        """Hộp 'Thông tin cảnh báo' hiện sau khi bấm Gán đơn:
          - đơn có 'thời gian hẹn giao lại' (#13024) -> bấm 'Gán đơn' (xác nhận gán)
          - đơn 'không đúng trạng thái để thêm' (#10053) -> bấm 'Xóa'
          - xong hết -> bấm 'Thêm vào chuyến đi'
        -> True nếu đã xử lý hộp này, False nếu không có hộp."""
        p = self.page
        md = p.locator(S.MODAL).filter(has_text=S.WARN_MODAL_TEXT)
        if not await md.count() or not await md.last.is_visible():
            return False
        box = md.last
        has = (await box.get_by_role("button", name=S.BTN_WARN_ASSIGN).count()
               or await box.get_by_role("button", name=S.BTN_WARN_DEL).count()
               or await box.get_by_role("button", name=S.BTN_WARN_ADD).count())
        if not has:                                         # hộp đang đóng, không còn nút nào
            return False
        self.at("xử lý hộp 'Thông tin cảnh báo': gán đơn hẹn / xóa đơn không thêm được")
        gan = xoa = 0
        for _ in range(80):                                 # 1) xác nhận gán mọi đơn hẹn giao
            b = box.get_by_role("button", name=S.BTN_WARN_ASSIGN)
            if not await b.count():
                break
            try:
                await b.first.click(); gan += 1; await asyncio.sleep(0.4)
            except Exception:
                break
        for _ in range(300):                                # 2) xóa mọi đơn không thêm được
            b = box.get_by_role("button", name=S.BTN_WARN_DEL)
            if not await b.count():
                break
            try:
                await b.first.click(); xoa += 1; await asyncio.sleep(0.35)
            except Exception:
                break
        with contextlib.suppress(Exception):                # 3) Thêm vào chuyến đi
            add = box.get_by_role("button", name=S.BTN_WARN_ADD).first
            await add.wait_for(state="visible", timeout=5000)
            await add.click()
            await asyncio.sleep(1.0)
            await md.last.wait_for(state="hidden", timeout=8000)
        parts = []
        if gan:
            parts.append(f"xác nhận gán {gan} đơn hẹn giao")
        if xoa:
            parts.append(f"xóa {xoa} đơn không thêm được")
        if parts:
            msgs.insert(0, "Đơn cảnh báo: " + ", ".join(parts))
        return True

    async def wait_notice(self, errs_before=(), max_wait=600):
        """Đợi KẾT QUẢ CUỐI của Lastmile sau khi bấm Gán đơn – cái nào hiện trước thì dừng ngay:
          - hộp 'Thông báo' / chữ 'Thêm N đơn hàng vào chuyến đi … thành công'  -> thành công
          - thông báo lỗi góc màn hình dạng '#10006 - NVPTTT chưa bắt đầu ca…'   -> thất bại, kèm lý do
        Trong lúc chờ KHÔNG tải lại / đóng trang. max_wait (10 phút) chỉ là chốt an toàn khi trang treo.
        -> (chữ kết quả | None, các thông báo khác, 'ok' | 'loi' | None)"""
        p, msgs, t0, last_log = self.page, [], time.time(), 0.0
        while time.time() - t0 < max_wait:
            try:
                if await self._handle_warn_modal(msgs):     # hộp 'Thông tin cảnh báo' -> gán đơn hẹn / xóa đơn
                    await asyncio.sleep(0.5)
                    continue
                body = await p.inner_text("body")
                m = S.ASSIGN_DONE_RE.search(body)
                if m:                                           # có câu "Thêm N đơn … thành công" ở bất kỳ đâu
                    return " ".join(m.group(0).split()), msgs, "ok"
                errs = [e for e in (" ".join(x.split()) for x in S.ERR_LINE_RE.findall(body)) if e not in errs_before]
                if errs:                                        # "#10006 - NVPTTT chưa bắt đầu ca làm việc"
                    await asyncio.sleep(0.8)                    # gom thêm lỗi hiện cùng lúc
                    more = [" ".join(x.split()) for x in S.ERR_LINE_RE.findall(await p.inner_text("body"))]
                    errs = list(dict.fromkeys(e for e in errs + more if e not in errs_before))
                    return "; ".join(errs), msgs, "loi"
                notice = p.locator(S.MODAL).filter(has=p.locator(S.MODAL_TITLE, has_text="Thông báo"))
                if await notice.count() and await notice.last.is_visible():
                    await asyncio.sleep(0.5)
                    text = " ".join((await notice.last.inner_text()).split())
                    text = re.sub(r"^Thông báo\s*", "", text)
                    text = re.sub(r"\s*(Đóng|OK|Xác nhận|Đồng ý)\s*$", "", text)
                    return text, msgs, ("ok" if "thành công" in text.lower() else "loi")
                for t in await p.locator(S.TOAST).all_inner_texts():
                    t = " ".join(t.split())
                    if not t or t in msgs:
                        continue
                    msgs.append(t)
                    low = t.lower()
                    if any(w in low for w in ("thất bại", "không thể", "lỗi", "chưa bắt đầu", "không hợp lệ")):
                        return t, msgs, "loi"
            except Exception:
                pass
            if time.time() - last_log > 30:
                last_log = time.time()
                log.info("[luong %s] dang cho ket qua Lastmile (%ds)", self.worker, int(time.time() - t0))
            await asyncio.sleep(0.5)
        msgs.append(f"Chờ {max_wait // 60} phút vẫn chưa thấy kết quả của Lastmile")
        return None, msgs, None

    @on_tab("lm")
    async def assign_scanned(self, nv, rounds=3):
        """Lệnh /gd: gán hết đơn đã quét của tài xế. Mỗi lượt đợi hộp 'Thông báo' rồi mới làm tiếp;
        nếu tài xế vẫn còn đơn trong tab thì gán thêm lượt nữa (tối đa `rounds` lượt)."""
        total, msgs, name, status, notice_any = 0, [], nv, "", False
        still = []
        for i in range(rounds):
            r = await self._assign_scanned_once(nv)
            name, status = r["name"], r["status"] or status
            notice_any = notice_any or r["notice"]
            if r["added"] is not None:
                total += r["added"]
            msgs += [x for x in r["msgs"] if x not in msgs]
            self.at("kiểm tra lại tab Tài xế đã quét")
            still = [d for d in await self.list_scanned() if d[0] == nv]
            if not still or r["added"] in (None, 0):
                break                                          # hết đơn, hoặc lượt này không gán được -> dừng
        low = " ".join(msgs).lower()
        bad = any(w in low for w in ("lỗi", "thất bại", "không thể", "chưa thấy kết quả", "chưa bắt đầu"))
        ok = not still and not bad
        shot = None if ok else await self.shot(f"loi_gd_{nv}")
        if still:
            msgs.append(f"Tài xế vẫn còn {still[0][2]} đơn trong tab Tài xế đã quét")
        return {"name": name, "status": status, "button": "Gán đơn", "msgs": msgs, "ok": ok,
                "shot": shot, "added": total}

    # ---------- /xd: xoá đơn khỏi danh sách "Tài xế đã quét" ----------
    @on_tab("lm")
    async def open_driver(self, nv, reload=True):
        """Mở tab Tài xế đã quét và chọn ĐÚNG tài xế nv, chờ danh sách đơn bên phải là của nv rồi mới trả về.
        Danh sách tài xế dài (10–20+ người) thì cuộn khung trái để tìm. -> False nếu nv không có trong danh sách."""
        p = self.page
        if reload:
            await self.open_assign("SCANNED_BY_EMPLOYEE")
            await p.get_by_text(S.TAB_SCANNED).first.click()
        items = p.locator(S.PANEL_SCANNED).locator(S.SCANNED_ITEM)
        t0 = time.time()
        while time.time() - t0 < 8 and not await items.count():
            await asyncio.sleep(0.3)
        name_re = re.compile(rf"(?<!\d){nv}\s*-")
        item = items.filter(has_text=name_re)
        if not await item.count():                       # có thể nằm dưới, ngoài khung -> cuộn khung trái tìm
            for _ in range(30):
                moved = await p.evaluate("""() => {
                    const it = document.querySelector('[class*="_employeeItem_"]');
                    let el = it && it.parentElement;
                    while (el && el.scrollHeight <= el.clientHeight + 2) el = el.parentElement;
                    if (!el) return false;
                    const before = el.scrollTop; el.scrollTop += el.clientHeight * 0.8;
                    return el.scrollTop !== before; }""")
                await asyncio.sleep(0.4)
                if await item.count() or not moved:
                    break
        if not await item.count():
            return False
        m = re.search(r"\((\d+)\s*đơn", await item.first.inner_text())
        want = int(m.group(1)) if m else None             # số đơn của tài xế này -> danh sách phải đúng số này
        orders = p.locator(S.PANEL_SCANNED).locator(S.ORDER_ITEM)
        footer = p.get_by_text(re.compile(rf"Tài xế đã quét:\s*{nv}(?!\d)"))

        async def is_ready():
            if not await p.locator(S.ACTIVE_ITEM).filter(has_text=name_re).count():
                return False
            if not await footer.count():
                return False
            n = await orders.count()
            return n == want if want else n > 0

        if not reload and await is_ready():
            return True                     # đang chọn đúng tài xế, danh sách đúng -> KHÔNG bấm lại
        self.at(f"bấm tài xế {nv}")
        await item.first.scroll_into_view_if_needed()
        await item.first.click()
        t0, ok = time.time(), False
        while time.time() - t0 < 12:        # chờ danh sách bên phải ĐỔI sang đơn của nv (không đọc nhầm danh sách cũ)
            if await is_ready():
                ok = True
                break
            await asyncio.sleep(0.3)
        if not ok:                          # số đơn có thể vừa đổi: chỉ cần đúng tài xế + có danh sách
            ok = bool(await p.locator(S.ACTIVE_ITEM).filter(has_text=name_re).count() and await footer.count()
                      and await orders.count())
            if not ok:
                raise StepError(f"Không mở được danh sách đơn của {nv} (đã bấm nhưng danh sách bên phải chưa đổi)")
        await asyncio.sleep(0.3)
        return True

    @on_tab("lm")
    async def driver_orders(self):
        """Đơn của tài xế đang chọn, theo thứ tự trên -> dưới: [(mã, loại)]"""
        out = []
        for t in await self.page.locator(S.PANEL_SCANNED).locator(S.ORDER_ITEM).all_inner_texts():
            parts = [x.strip() for x in t.split("\n") if x.strip()]
            parts = [x for x in parts if not S.BTN_REMOVE.search(x)]
            if parts:
                out.append((parts[0].upper(), parts[1] if len(parts) > 1 else ""))
        return out

    @on_tab("lm")
    async def scanned_map(self):
        """{nv: (tên, [(mã, loại)...])} của mọi tài xế trong tab Tài xế đã quét (dùng để dò đơn)."""
        drivers = await self.list_scanned()
        out = {}
        for nv, name, _ in drivers:
            self.at(f"đọc đơn của {nv} - {name}")
            if await self.open_driver(nv, reload=False):
                out[nv] = (name, await self.driver_orders())
        return out

    @on_tab("lm")
    async def remove_orders(self, nv, codes, reload=True):
        """Xoá các mã khỏi danh sách đã quét của nv. -> {mã: 'ok' | 'khong_co' | 'loi: …'}"""
        if not await self.open_driver(nv, reload):
            return {c: "khong_tai_xe" for c in codes}
        p, res = self.page, {}
        rows = p.locator(S.PANEL_SCANNED).locator(S.ORDER_ITEM)
        def first_line(t):
            parts = [x.strip() for x in t.split("\n") if x.strip() and not S.BTN_REMOVE.search(x)]
            return parts[0].upper() if parts else ""

        async def find_idx(c):
            """Vị trí dòng của mã (đếm đúng theo thứ tự các dòng trên trang), chờ danh sách tải tối đa 8 giây."""
            t0 = time.time()
            while time.time() - t0 < 8:
                for i, t in enumerate(await rows.all_inner_texts()):
                    if first_line(t) == c.upper():
                        return i
                await asyncio.sleep(0.4)
            return -1

        for c in codes:
            idx = await find_idx(c)
            if idx < 0:
                res[c] = "khong_co"
                continue
            row = rows.nth(idx)                     # chọn theo vị trí (so chữ trên cả dòng dễ trượt vì chữ dính nhau)
            self.at(f"bấm 'Xoá khỏi danh sách' đơn {c} của {nv}")
            errs0 = await self.page_errors()
            await row.get_by_role("button", name=S.BTN_REMOVE).click()
            self.final_clicked = True               # chỉ tính là "đã bấm nút cuối" khi bấm được thật
            await self.confirm_modal(2)
            t0, gone = time.time(), False
            while time.time() - t0 < 8:             # chờ mã biến mất khỏi danh sách
                if c.upper() not in [first_line(t) for t in await rows.all_inner_texts()]:
                    gone = True
                    break
                await asyncio.sleep(0.3)
            if not gone:
                errs = [e for e in await self.page_errors() if e not in errs0]
                msgs = await self.collect_msgs(1.5)
                res[c] = "loi: " + ("; ".join(errs + msgs) or "đơn vẫn còn trong danh sách")
            else:
                res[c] = "ok"
        return res

    # ---------- Chặn in: tìm chuyến đang chạy của tài xế + đọc trang Bắn kiểm ----------
    # ---------------- /rd: rã dư ----------------
    async def _focus(self, loc):
        """2.5.1: đưa ô nhập vào giữa màn hình rồi focus bằng JS – KHÔNG bấm chuột (thanh tìm kiếm đầu trang / hộp
        thông báo che ô nhập làm cú bấm bị chặn -> TimeoutError)."""
        try:
            await loc.evaluate("e => { e.scrollIntoView({block: 'center'}); e.focus(); }")
        except Exception:
            await loc.click(timeout=5000)

    async def _reload_if_asked(self, wait_sel=None):
        """2.5.1: GHN hiện hộp 'tải lại trang' (#reloadModal) chặn mọi thao tác -> tải lại trang (tối đa 2 lần / lệnh).
        -> True nếu đã tải lại."""
        p = self.page
        try:
            m = p.locator(S.RELOAD_MODAL)
            if not (await m.count() and await m.first.is_visible()):
                return False
        except Exception:
            return False
        self._reloads = getattr(self, "_reloads", 0) + 1
        if self._reloads > 2:
            raise StepError("Trang GHN liên tục đòi tải lại – đã dừng để an toàn, hãy thử lại sau ít phút.")
        log.info("Trang GHN doi tai lai (%s) -> tai lai", self._reloads)
        await p.reload(wait_until="domcontentloaded")
        if wait_sel:
            with contextlib.suppress(Exception):
                await p.locator(wait_sel).first.wait_for(timeout=20000)
        return True

    async def _close_dialog(self):
        with contextlib.suppress(Exception):
            await self.page.get_by_role("button", name=re.compile(r"^\s*Đóng\s*$")).last.click()
            await asyncio.sleep(0.3)

    async def _unpack_ready(self, pkg, timeout=12):
        """Mở trang rã của kiện pkg; True nếu còn ô bắn mã VÀ kiện chưa Kết thúc."""
        p = self.page
        self.at(f"mở trang rã kiện {pkg}")
        if not (self.shared and p.url == S.UNPACK_URL.format(pkg) and not await self.on_verify_page()
                and await p.locator(S.UNPACK_INPUT).first.is_visible() and not await self._reload_if_asked(S.UNPACK_INPUT)):
            await self.go(S.UNPACK_URL.format(pkg))            # đang mở sẵn đúng kiện thì dùng luôn
        else:
            dlg = p.locator("h5").filter(has_text=S.RD_DIALOG)
            if await dlg.count() and await dlg.first.is_visible():
                await self._close_dialog()
        t0 = time.time()
        while time.time() - t0 < timeout:
            if "login" in (p.url or "").lower():
                raise LoginRequired()
            with contextlib.suppress(Exception):
                if await p.locator(S.PKG_COMPLETED).count():        # nhãn "Kết thúc" -> kiện đã xong
                    return False
                if await p.locator(S.UNPACK_INPUT).first.is_visible():
                    return True
            await asyncio.sleep(0.5)
        return False

    async def _set_unpack_status(self):
        """Đặt ô 'Tình trạng' = Đang rã (select2): mở dropdown rồi bấm option; dự phòng đặt thẳng <select>."""
        p = self.page
        with contextlib.suppress(Exception):
            cur = p.locator(S.STATUS_SELECT + " .select2-selection__rendered").first
            if await cur.count() and S.STATUS_UNPACKING in (await cur.inner_text()):
                return
        try:
            await p.locator(S.STATUS_SELECT + " .select2-selection").first.click()
            await asyncio.sleep(0.3)
            await p.locator("li.select2-results__option",
                            has_text=re.compile(r"^\s*Đang rã\s*$")).first.click(timeout=4000)
            await asyncio.sleep(0.3)
            return
        except Exception:
            pass
        with contextlib.suppress(Exception):
            await p.evaluate("""(sel) => {
                const s = document.querySelector(sel + ' select');
                if (!s) return;
                s.value = 'UNPACKING';
                if (window.jQuery) jQuery(s).val('UNPACKING').trigger('change');
                else s.dispatchEvent(new Event('change', {bubbles: true}));
            }""", S.STATUS_SELECT)

    async def find_unpacking_package(self):
        """Danh sách kiện: Tình trạng = Đang rã, từ ngày (hôm nay - 30) -> chưa có thì 60, tối đa 90 ngày.
        Chỉ lấy kiện của đúng bưu cục đang chọn trên Lastmile (đọc tự động, không ghi cứng). -> (mã kiện, số ngày) hoặc (None, số ngày)."""
        p = self.page
        for days in (30, 60, 90):
            self.at(f"tìm kiện Đang rã trong {days} ngày")
            await self.go(S.PKG_SEARCH_URL)
            if "login" in (p.url or "").lower():
                raise LoginRequired()
            await p.locator(S.FROM_TIME).first.wait_for(timeout=20000)
            await self._set_unpack_status()
            day = time.strftime("%d/%m/%Y", time.localtime(time.time() - days * 86400)) + " 00:00"
            inp = p.locator(S.FROM_TIME).first
            await inp.click()
            await inp.fill("")
            await inp.type(day, delay=20)
            await inp.press("Enter")
            await p.keyboard.press("Escape")
            with contextlib.suppress(Exception):               # trang không nhận chữ gõ -> đặt thẳng giá trị
                if (await inp.input_value()).strip() != day:
                    await inp.evaluate("(el, v) => { el.value = v; el.dispatchEvent(new Event('change', {bubbles:true})); }", day)
            await p.get_by_role("button", name=re.compile(r"^\s*Tìm kiếm\s*$", re.I)).first.click()
            pkg, growl = None, ""
            t0 = time.time()
            while time.time() - t0 < 15:
                await asyncio.sleep(0.8)
                with contextlib.suppress(Exception):
                    g = p.locator(S.GROWL)
                    if await g.count():
                        growl = " ".join((await g.last.inner_text()).split())
                rows = await p.evaluate("""(sel) => [...document.querySelectorAll('tr')].map(tr => {
                        const a = tr.querySelector(sel); if (!a) return null;
                        const m = /packageCode=([^&]+)/.exec(a.getAttribute('href') || '');
                        const unpacking = !!tr.querySelector('.package-status.UNPACKING') || /đang rã/i.test(tr.innerText);
                        return {code: m ? decodeURIComponent(m[1]) : a.innerText.trim(), text: tr.innerText, unpacking};
                    }).filter(Boolean)""", S.PKG_LINK)
                cand = [r for r in rows if r["unpacking"]] or rows
                kho = await self.my_kho()
                pick = [r for r in cand if kho and kho in r["text"]]
                if not pick and cand and (not kho or not any(re.search(r"(?<!\d)2\d{7}(?!\d)", r["text"]) for r in cand)):
                    pick = cand                                # trang không ghi mã kho nào -> không phân biệt được, lấy như cũ
                if cand and not pick:
                    log.warning("Ra du: co kien Dang ra nhung khong phai kho %s -> bo qua", kho)
                    break
                if pick:
                    pkg = pick[0]["code"].strip()
                    break
                if growl or await p.get_by_text(re.compile(r"Không tìm thấy", re.I)).count():
                    break
            if pkg:
                return pkg, days
            if "3 tháng" in growl:
                return None, days
        return None, 90

    @on_tab("rd")
    async def unpack_excess(self, codes, cache_file, on_progress=None):
        """/rd: rã dư từng mã một vào kiện đang rã. Nhớ mã kiện (cache). Kiện lỗi/đóng/Kết thúc -> tự tìm kiện mới,
        thử lại CHÍNH mã đó. -> {"pkg","days","results":[(mã,ok,note)], "swaps":[(kiện cũ, lý do, kiện mới)]}"""
        p = self.page
        days = None
        pkg = None
        with contextlib.suppress(Exception):
            pkg = open(cache_file, encoding="utf-8").read().strip() or None
        swaps = []

        async def new_kien(reason, old):
            nonlocal pkg, days
            with contextlib.suppress(OSError):
                os.remove(cache_file)
            pkg, days = await self.find_unpacking_package()
            if pkg and await self._unpack_ready(pkg):
                with open(cache_file, "w", encoding="utf-8") as f:
                    f.write(pkg)
                if old:
                    swaps.append((old, reason, pkg))
                return True
            pkg = None
            return False

        if not pkg or not await self._unpack_ready(pkg):
            pkg = None
            if not await new_kien("khởi đầu", None):
                return {"pkg": None, "days": days, "results": [], "swaps": swaps}

        async def count():
            with contextlib.suppress(Exception):
                return int(re.sub(r"\D", "", await p.locator(S.EXCESS_COUNT).first.inner_text()) or 0)
            return None

        results = []
        for i, code in enumerate(codes, 1):
            if on_progress:
                with contextlib.suppress(Exception):
                    await on_progress(i, len(codes), pkg)
            done = False
            for _ in range(4):                                 # tối đa đổi 3 kiện cho 1 mã
                if not await p.locator(S.UNPACK_INPUT).first.is_visible():
                    if not await new_kien("kiện đã đóng", pkg):
                        results += [(c, False, "Không còn kiện đang rã") for c in codes[i - 1:]]
                        return {"pkg": pkg, "days": days, "results": results, "swaps": swaps}
                    continue
                if await self._reload_if_asked(S.UNPACK_INPUT):
                    continue                                    # tải lại xong -> kiểm tra ô nhập rồi thử lại CHÍNH mã này
                self.at(f"rã dư {code} vào kiện {pkg}")
                before = await count()
                inp = p.locator(S.UNPACK_INPUT).first
                await self._focus(inp)                          # focus vào ô (không bấm chuột) rồi mới dán
                await inp.fill("")
                await p.keyboard.insert_text(code)
                await inp.press("Enter")
                ok, note, kien_bad = None, "Trang chưa báo kết quả", False
                t0 = time.time()
                while time.time() - t0 < 12:
                    await asyncio.sleep(0.4)
                    dlg = p.locator("h5").filter(has_text=S.RD_DIALOG)
                    if await dlg.count() and await dlg.first.is_visible():
                        note = " ".join((await dlg.first.inner_text()).split())
                        await self._close_dialog()
                        if S.KIEN_ERR.search(note):             # lỗi cấp KIỆN -> đổi kiện
                            kien_bad = True
                        else:                                   # lỗi cấp đơn -> đơn này hỏng
                            ok = False
                        break
                    now = await count()
                    if before is not None and now is not None and now > before:
                        ok, note = True, ""
                        break
                    if not await p.locator(S.UNPACK_INPUT).first.is_visible():
                        kien_bad, note = True, "Kiện vừa đóng"
                        break
                if kien_bad:
                    if await new_kien(note, pkg):
                        continue                                # thử lại CHÍNH mã này ở kiện mới
                    results.append((code, False, "Kiện lỗi, không tìm được kiện khác"))
                    done = True
                    break
                results.append((code, ok, note))
                done = True
                break
            if not done:
                results.append((code, False, "Thử nhiều kiện vẫn không rã được"))
        return {"pkg": pkg, "days": days, "results": results, "swaps": swaps}

    # ---------- /dc: địa chỉ người nhận ----------
    async def _dc_pairs(self):
        """Các cặp (tên mục, giá trị) ĐANG HIỂN THỊ trên trang (bỏ khung bị ẩn class 'hidden'), đánh số để chụp ảnh."""
        return await self.page.evaluate("""(sel) => {
                document.querySelectorAll('[data-ghnbot-i]').forEach(e => e.removeAttribute('data-ghnbot-i'));
                const out = [];
                for (const el of document.querySelectorAll(sel)) {
                    if (!el.offsetParent || !el.getClientRects().length) continue;      // đang bị ẩn -> bỏ
                    el.setAttribute('data-ghnbot-i', out.length);
                    const v = el.nextElementSibling;
                    out.push({k: (el.innerText || '').trim(), v: v ? (v.innerText || '').trim() : ''});
                }
                return out; }""", S.DC_LABEL)

    def _dc_receiver_addr(self, pairs):
        """-> (chỉ số dòng 'Địa chỉ' của NGƯỜI NHẬN, chỉ số dòng 'Người nhận') hoặc (None, None)."""
        ri = next((i for i, x in enumerate(pairs) if S.DC_RECEIVER.match(x["k"])), None)
        if ri is None:
            return None, None
        ai = next((i for i in range(ri + 1, len(pairs)) if S.DC_ADDR.match(pairs[i]["k"])), None)
        return ai, ri

    async def _hide_cod(self, el):
        """Che tiền ở mọi dòng "Thu người nhận" / COD trong khung sắp chụp, kể cả số đó lặp lại chỗ khác. -> True nếu sạch."""
        return await el.evaluate("""(root, [label, src, flags]) => {
            const re = new RegExp(src, flags), CHE = '********** (bot đã che)', tien = new Set();
            for (const k of document.querySelectorAll(label)) {
                if (!re.test(k.innerText || k.textContent || '')) continue;
                const v = k.nextElementSibling;
                if (!v) return false;
                for (const m of (v.textContent || '').match(/\\d[\\d.,]{3,}/g) || []) tien.add(m);
                v.textContent = CHE;
            }
            const w = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
            while (w.nextNode()) for (const t of tien)
                if (w.currentNode.data.includes(t)) w.currentNode.data = w.currentNode.data.split(t).join('*****');
            return ![...root.querySelectorAll(label)].some(k => re.test(k.textContent || '')
                && /\\d/.test((k.nextElementSibling || {}).textContent || ''));
        }""", [S.DC_LABEL, S.DC_COD.pattern, "i"])

    @on_tab("dc")
    async def order_address(self, code, show_cod=False):
        """/dc: mở Thông tin đơn hàng -> BẤM CON MẮT (mở thông tin khách) -> chờ khung che (#hide-div) bị ẩn và địa chỉ
        hết dấu * -> đọc dòng "Địa chỉ" đầu tiên SAU "Người nhận" trong khung ĐANG HIỆN. Ảnh gửi đi: che lại tên + SĐT
        người nhận; show_cod=False thì che cả tiền "Thu người nhận". -> {"addr","status","kho","shot"} hoặc {"err": "..."}"""
        p, self.private = self.page, True
        self.at(f"mở thông tin đơn {code}")
        await self.go(S.DC_URL.format(code))
        eye, t0 = p.locator(S.DC_EYE).first, time.time()
        while True:                                             # chờ trang tải xong (thấy con mắt)
            if "login" in (p.url or "").lower():
                raise LoginRequired()
            with contextlib.suppress(Exception):
                if await eye.is_visible():
                    break
            with contextlib.suppress(Exception):
                body = await p.inner_text("body")
                if S.DC_NOT_FOUND.search(body) and code.upper() in body.upper():
                    return {"err": "Không tìm thấy đơn này trên hệ thống"}
            if time.time() - t0 > 20:
                return {"err": "Trang thông tin đơn không hiện nút xem (con mắt) – mã sai hoặc trang chưa tải xong"}
            await asyncio.sleep(0.4)
        pairs, ai = [], None
        for attempt in range(2):                                # bấm con mắt (thử lại 1 lần nếu chưa mở)
            self.at(f"bấm con mắt xem địa chỉ đơn {code}")
            with contextlib.suppress(Exception):
                await eye.click(timeout=5000)
            t0 = time.time()
            while time.time() - t0 < 8:
                await asyncio.sleep(0.4)
                pairs = await self._dc_pairs()
                ai, _ = self._dc_receiver_addr(pairs)
                masked_hidden = await p.evaluate("""(sel) => { const d = document.querySelector(sel);
                        return !d || d.classList.contains('hidden') || !d.offsetParent; }""", S.DC_MASKED)
                if ai is not None and masked_hidden and not S.DC_MASK.match(pairs[ai]["v"] or "*"):
                    break
            if ai is not None and not S.DC_MASK.match(pairs[ai]["v"] or "*"):
                break
        if ai is None:
            return {"err": "Không thấy mục Người nhận / Địa chỉ trên trang"}
        if S.DC_MASK.match(pairs[ai]["v"] or "*"):
            return {"err": "Đã bấm con mắt nhưng địa chỉ vẫn bị che (***) – tài khoản bot có thể không có quyền xem"}
        get = lambda name: next((x["v"] for x in pairs if x["k"].lower() == name), "")
        addr = pairs[ai]["v"]
        shot = None
        with contextlib.suppress(Exception):
            _, ri = self._dc_receiver_addr(pairs)
            # che TÊN + SĐT người nhận trên trang trước khi chụp (ảnh chỉ để lộ địa chỉ giao hàng)
            await p.evaluate("""([ri, ai]) => { document.querySelectorAll('[data-ghnbot-i]').forEach(k => {
                    const i = +k.getAttribute('data-ghnbot-i');
                    const sdt = /^\\s*SĐT\\s*$/i.test(k.innerText || '');
                    if (((i >= ri && i < ai) || sdt) && k.nextElementSibling)
                        k.nextElementSibling.innerText = '********** (bot đã che)'; }); }""", [ri, ai])
            box = await p.evaluate_handle("""(i) => {
                    const a = document.querySelector('[data-ghnbot-i="0"]'), b = document.querySelector('[data-ghnbot-i="' + i + '"]');
                    let n = a; while (n && !n.contains(b)) n = n.parentElement; return n;
                }""", ai)
            el = box.as_element()
            if el and not show_cod and not await self._hide_cod(el):
                el = None                                      # không che chắc chắn được tiền thu -> không gửi ảnh
            if el:
                shot = os.path.join(SHOTS, f"{time.strftime('%Y%m%d_%H%M%S')}_dc_{code}.png")
                await el.screenshot(path=shot, timeout=8000)
        return {"addr": addr, "status": get("trạng thái vận hành"), "kho": get("kho hiện tại"), "shot": shot}

    # ---------- /cck /cht: chuyển hàng cồng kềnh / hàng thường ----------
    async def _print_box_checked(self):
        """Ô 'In lại Vận đơn' đang bật? (hỗ trợ ô kiểu iCheck: lớp 'checked' ở khung bọc) – None nếu không thấy ô."""
        return await self.page.evaluate("""(sel) => { const el = document.querySelector(sel); if (!el) return null;
                const w = el.closest('[class*="icheck"],[class*="iradio"]') || el.parentElement;
                return !!(el.checked || (w && w.classList && w.classList.contains('checked'))); }""", S.BULKY_PRINT_CHK)

    async def _ensure_no_reprint(self):
        """BẮT BUỘC tắt 'In lại Vận đơn' trước khi bắn mã. Không tắt được -> dừng hẳn (StepError)."""
        for _ in range(3):
            st = await self._print_box_checked()
            if st is None:
                raise StepError("Không thấy ô 'In lại Vận đơn' trên trang – đã dừng, không bắn mã.", user_error=True)
            if st is False:
                return
            self.at("tắt ô In lại Vận đơn")
            with contextlib.suppress(Exception):
                await self.page.locator(S.BULKY_PRINT_LABEL).first.click(timeout=4000)
            await asyncio.sleep(0.5)
            if await self._print_box_checked():                 # nhãn không ăn -> bấm thẳng vào ô
                with contextlib.suppress(Exception):
                    await self.page.locator(S.BULKY_PRINT_CHK).first.click(force=True, timeout=4000)
                await asyncio.sleep(0.5)
        raise StepError("Không tắt được ô 'In lại Vận đơn' – đã dừng để không in lại vận đơn.", user_error=True)

    @on_tab("ck")
    async def set_bulky(self, codes, to_bulky=True, on_progress=None):
        """Trang set-bulky: bấm 'Chuyển cồng kềnh' (to_bulky) / 'Chuyển hàng thường', tắt 'In lại Vận đơn',
        bắn TỪNG mã + Enter, chờ kết quả từng mã. -> [(mã, True/False/None, ghi chú)]"""
        p = self.page
        name = "cồng kềnh" if to_bulky else "hàng thường"
        self.at("mở trang chuyển cồng kềnh")
        link = p.get_by_text(S.BULKY_LINK[to_bulky]).first
        if not (self.shared and p.url.startswith(S.BULKY_URL) and not await self.on_verify_page()
                and await link.is_visible() and not await self._reload_if_asked(S.BULKY_SCANNER)):
            await self.go(S.BULKY_URL)
        t0 = time.time()
        while not await link.is_visible():
            if "login" in (p.url or "").lower():
                raise LoginRequired()
            if time.time() - t0 > 20:
                raise StepError(f"Trang chuyển cồng kềnh không có nút 'Chuyển {name}'.")
            await asyncio.sleep(0.5)
        self.at(f"bấm Chuyển {name}")
        await link.click()
        scanner = p.locator(S.BULKY_SCANNER).first
        t0 = time.time()
        while True:                                             # xác nhận ĐÚNG chế độ qua chữ gợi ý của ô bắn mã
            with contextlib.suppress(Exception):
                if await scanner.is_visible() and S.BULKY_PLACEHOLDER[to_bulky].search(
                        await scanner.get_attribute("placeholder") or ""):
                    break
            if time.time() - t0 > 10:
                raise StepError(f"Không vào được chế độ 'Chuyển {name}' (ô bắn mã chưa đúng) – đã dừng.", user_error=True)
            await asyncio.sleep(0.4)
        results = []
        for i, code in enumerate(codes, 1):
            if on_progress:
                with contextlib.suppress(Exception):
                    await on_progress(i, len(codes))
            try:
                await self._reload_if_asked(S.BULKY_SCANNER)
                await self._ensure_no_reprint()                # kiểm tra lại TRƯỚC MỖI mã
                if not S.BULKY_PLACEHOLDER[to_bulky].search(await scanner.get_attribute("placeholder") or ""):
                    raise StepError(f"Trang tự đổi chế độ giữa chừng – đã dừng ở mã {code}.", user_error=True)
            except StepError as e:
                if not results:                                 # chưa bắn mã nào -> báo lỗi cả lệnh
                    raise
                results += [(c, False, f"Chưa chuyển: {e}") for c in codes[i - 1:]]   # giữ kết quả các mã đã xong
                return results
            snap = await p.evaluate("""(c) => ({growl: document.querySelectorAll('.blockui-growl').length,
                    rows: [...document.querySelectorAll('tr')].filter(t => (t.innerText || '').toUpperCase().includes(c)).length})""",
                                    code)
            self.at(f"bắn mã {code} ({name})")
            await self._focus(scanner)
            await scanner.fill("")
            await p.keyboard.insert_text(code)
            await scanner.press("Enter")
            self.final_clicked = True                           # đã gửi mã -> không tự thử lại cả lệnh
            results.append((code, *await self._bulky_result(code, snap)))
        return results

    async def _bulky_result(self, code, snap, timeout=10):
        """Chờ trang báo kết quả 1 mã: hộp thông báo / growl / dòng mới trong bảng. -> (True/False/None, ghi chú)"""
        p, t0 = self.page, time.time()
        while time.time() - t0 < timeout:
            await asyncio.sleep(0.4)
            with contextlib.suppress(Exception):
                dlg = p.locator(".modal:visible, .bootbox:visible, [role=dialog]:visible").last
                if await dlg.count():
                    txt = " ".join((await dlg.inner_text()).split())
                    if txt:
                        await self._close_dialog()
                        return (True, "") if S.BULKY_OK.search(txt) else (False, txt[:160])
            st = await p.evaluate("""(c) => { const g = [...document.querySelectorAll('.blockui-growl')];
                    const rows = [...document.querySelectorAll('tr')].filter(t => (t.innerText || '').toUpperCase().includes(c));
                    return {growl: g.length, gtext: g.length ? g[g.length - 1].innerText : '', rows: rows.length,
                            rtext: rows.length ? rows[rows.length - 1].innerText : ''}; }""", code)
            if st["growl"] > snap["growl"]:
                txt = " ".join(st["gtext"].split())
                return (True, "") if S.BULKY_OK.search(txt) else (False, txt[:160] or "Trang báo lỗi")
            if st["rows"] > snap["rows"]:
                txt = " ".join(st["rtext"].split())
                if S.BULKY_ERR.search(txt) and not S.BULKY_OK.search(txt):
                    return False, txt[:160]
                return True, ""
        return None, "Trang chưa báo kết quả"

    async def _open_trip_tab(self, tab_re):
        """Menu Chuyến đi → DS chuyến đi → bấm tab (CHƯA BẮT ĐẦU / ĐANG CHẠY)."""
        p = self.page
        for full in (False, True):               # lần 2 (chỉ khi lần 1 không thấy dữ liệu mới): tải lại cả trang
            self._force = full
            try:
                await self.open_assign()
            finally:
                self._force = False
            n = self.net.done if self.shared else 0
            lst = p.get_by_text(S.MENU_TRIP_LIST).first
            if not await lst.is_visible():
                await p.get_by_text(S.MENU_TRIP).first.click()
                await asyncio.sleep(0.5)
            await lst.click()
            tab = p.get_by_role("tab", name=tab_re)
            await tab.first.wait_for(timeout=15000)
            await tab.first.click()
            await self.settle(8)
            if not self.shared or await self.net.new_data(n):
                return

    async def _new_rows(self):
        """Các dòng chuyến ở trang hiện tại -> [{trip, nv, name, lgt, ready, can}]"""
        return await self.page.evaluate("""(sel) => [...document.querySelectorAll(sel.row)]
          .filter(tr => tr.offsetParent !== null).map(tr => {
            const d = tr.querySelector(sel.drv);
            const ps = d ? [...d.querySelectorAll('p')].map(x => x.innerText.trim()) : [];
            const tds = tr.querySelectorAll('td');
            const cb = tr.querySelector('input[type=checkbox]');
            const b = [...tr.querySelectorAll('button')].find(x => x.innerText.trim() === 'Bắt đầu');
            return {trip: tr.getAttribute('data-row-key'), nv: ps[0] || '', name: ps[1] || '',
                    lgt: tds[2] ? tds[2].innerText.trim() : '', ready: cb ? cb.checked : true,
                    can: !!b && !b.disabled};
          })""", {"row": S.TRIP_ROW, "drv": S.DRIVER_CELL})

    async def _wait_rows(self, timeout=8):
        t0 = time.time()
        while time.time() - t0 < timeout:
            if await self.page.locator(S.TRIP_ROW).count() or await self.page.locator(".ant-empty").count():
                return
            await asyncio.sleep(0.4)

    async def _next_page(self):
        nxt = self.page.locator(".ant-pagination-next:not(.ant-pagination-disabled)")
        if not await nxt.count():
            return False
        await nxt.first.click()
        await self.settle(5)
        return True

    @on_tab("lm")
    async def start_trip(self, nv, trip=None):
        """/bd: bắt đầu chuyến CHƯA BẮT ĐẦU của tài xế nv (dò đúng MÃ NV ở cột CBĐP).
        -> {"none"} | {"multi": [..]} | {"notready": row} | {"ok": True/False/None, "trip", "lgt", "msg"}"""
        p = self.page
        self.at(f"mở DS chuyến đi – CHƯA BẮT ĐẦU ({nv})")
        await self._open_trip_tab(S.TAB_NEW)
        mine = []
        for page_no in range(15):                              # dò hết các trang
            await self._wait_rows()
            mine += [dict(r, page=page_no) for r in await self._new_rows() if r["nv"] == nv]
            if not await self._next_page():
                break
        if trip:
            mine = [r for r in mine if r["trip"] == trip]
        if not mine:
            return {"none": True}
        if len(mine) > 1:
            return {"multi": mine}
        row = mine[0]
        self.at(f"bấm Bắt đầu chuyến {row['trip']}")
        await self._open_trip_tab(S.TAB_NEW)                   # về trang 1 rồi tới đúng trang có dòng đó
        for _ in range(row["page"]):
            await self._wait_rows()
            await self._next_page()
        await self._wait_rows()
        tr = p.locator(f'{S.TRIP_ROW}[data-row-key="{row["trip"]}"]')
        await tr.first.wait_for(timeout=10000)
        cell = (await tr.first.locator(S.DRIVER_CELL).first.inner_text()).split()
        if not cell or cell[0] != nv:                           # kiểm tra lần cuối: đúng mã NV mới bấm
            raise StepError(f"Dòng chuyến {row['trip']} không phải của {nv} – không bấm.", user_error=True)
        # ô 'Sẵn sàng' chưa tích -> tích vào trước khi bấm Bắt đầu
        cb = tr.first.locator(S.READY_CHECK).first
        if await cb.count():
            checked = True
            with contextlib.suppress(Exception):
                checked = await cb.is_checked()
            if not checked:
                self.at(f"tích ô Sẵn sàng cho chuyến {row['trip']}")
                ok = False
                with contextlib.suppress(Exception):
                    await cb.check(timeout=4000); ok = True
                if not ok:                                      # input bị ẩn -> bấm vào ô bọc
                    with contextlib.suppress(Exception):
                        await tr.first.locator(S.READY_BOX).first.click(timeout=4000)
                await asyncio.sleep(1.2)
        start_btn = tr.first.get_by_role("button", name=S.BTN_START).first
        locked = True
        with contextlib.suppress(Exception):
            locked = (await start_btn.count()) == 0 or await start_btn.is_disabled()
        if locked:                                              # tích rồi mà nút vẫn khoá -> báo chưa sẵn sàng
            return {"notready": dict(row, ready=False, can=False)}
        notice = await self._notice_snapshot()
        await start_btn.click()
        self.final_clicked = True
        msg = ""
        t0 = time.time()
        while time.time() - t0 < 20:                           # hộp xác nhận (nếu có) -> bấm đồng ý; chờ dòng biến mất
            dlg = p.locator(".ant-modal-wrap:visible .ant-modal, .ant-popover:visible, .ant-popconfirm:visible")
            if await dlg.count():
                btn = dlg.last.get_by_role("button", name=S.CONFIRM_BTN)
                if await btn.count():
                    with contextlib.suppress(Exception):
                        await btn.last.click()
                    await asyncio.sleep(1)
                    continue
            new = await self._new_notice(notice)
            if new:
                msg = new
                if re.search(r"#\d{4,}|lỗi|không thể|thất bại", new, re.I):
                    return {"ok": False, "trip": row["trip"], "lgt": row["lgt"], "msg": new}
            if not await tr.count():
                return {"ok": True, "trip": row["trip"], "lgt": row["lgt"], "msg": msg}
            await asyncio.sleep(0.5)
        return {"ok": None, "trip": row["trip"], "lgt": row["lgt"], "msg": msg}

    async def _notice_snapshot(self):
        with contextlib.suppress(Exception):
            return set(await self.page.locator(".ant-notification-notice, .ant-message-notice").all_inner_texts())
        return set()

    async def _new_notice(self, before):
        now = await self._notice_snapshot()
        new = [t.strip() for t in now - before if t.strip()]
        return " | ".join(new)[:300] if new else ""

    @on_tab("lm")
    async def find_trips(self, nv):
        """Mã chuyến ĐANG CHẠY của tài xế nv (DS chuyến đi → tab ĐANG CHẠY). -> [mã chuyến]"""
        p = self.page
        self.at(f"tìm chuyến đang chạy của {nv}")
        await self._open_trip_tab(S.TAB_ON_TRIP)
        row_re = re.compile(rf"(?<!\d){nv}(?!\d)")
        trips = []
        for _ in range(15):                                   # tối đa 15 trang danh sách
            rows = p.locator("tr").filter(has_text=row_re)
            t0 = time.time()
            while time.time() - t0 < 6 and not await rows.count():
                await asyncio.sleep(0.4)
            for i in range(await rows.count()):
                row = rows.nth(i)
                txt = await row.inner_text()
                found = S.TRIP_RE.findall(txt.upper())
                if not found:                                  # mã chuyến không hiện trên dòng -> Thao tác -> Bắn kiểm
                    try:
                        await row.get_by_text(S.BTN_THAO_TAC).first.click()
                        link = p.locator(S.LINK_BAN_KIEM).last
                        await link.wait_for(state="attached", timeout=5000)
                        href = await link.get_attribute("href") or ""
                        found = S.TRIP_RE.findall(href.upper())
                        await p.keyboard.press("Escape")
                    except Exception:
                        pass
                trips += [t for t in found if t not in trips]
            if trips:
                break
            nxt = p.locator(".ant-pagination-next:not(.ant-pagination-disabled)")
            if not await nxt.count():
                break
            await nxt.first.click()
            await self.settle(5)
        return trips

    @on_tab("lm")
    async def check_scan(self, trip):
        """Đọc trang Bắn kiểm của 1 chuyến. -> {mã: (mục, đã bắn kiểm?)} | None nếu không mở được."""
        p = self.page
        self.at(f"đọc trang Bắn kiểm chuyến {trip}")
        url = S.CHECK_SCAN_URL.format(trip)
        if not await self._switch(url, p.locator(S.VIEW_TITLE).first, lambda: self._route(S.ASSIGN_URL)):
            await self.go(url)
        try:
            await p.locator(S.VIEW_TITLE).first.wait_for(timeout=20000)
        except PWTimeout:
            if "/lastmile" not in p.url:
                raise LoginRequired()
            return None
        await self.settle(6)
        data = await p.evaluate(r"""() => {
            const titles = document.querySelectorAll('[class*="_viewTitle_"]');
            if (!titles.length) return [];
            const m = (titles[0].className.match(/_viewTitle_([a-z0-9]+)_/) || [])[1] || '';
            const els = document.querySelectorAll('[class*="_viewTitle_"], [class*="_itemOrder_' + m + '"]');
            let sec = '', out = [];
            els.forEach(e => {
              if (String(e.className).includes('_viewTitle_')) {
                sec = e.innerText.replace(/\(\s*\d+\s*\)/, '').trim();
              } else if (sec) {
                out.push([e.innerText.trim().toUpperCase(), sec, String(e.className).includes('_itemOrder__active')]);
              }
            });
            return out; }""")
        return {code: (sec, act) for code, sec, act in data if code}

    # ---------- /in: in phiếu trả hàng (In phiếu A5/trả → In nhiệt 80×80) ----------
    async def open_print_page(self):
        self.at("mở trang In phiếu A5/trả")
        box = self.page.locator(S.PRINT_TEXTAREA).first
        if self.shared or not await box.count():      # thẻ treo: ra trang Gán đơn rồi vào lại -> ô trống, không in lẫn đơn cũ
            await self.open_assign()
            await self.page.get_by_text(S.MENU_PRINT).first.click()
            await box.wait_for(timeout=20000)
        return box

    async def _check_slip(self, pop):
        """Trang phiếu in: đòi xác minh -> chờ người dùng tự bấm; trang lỗi -> trả lý do. "" = bình thường."""
        keep, waited = self.page, False
        try:
            self.page = pop
            if await asyncio.wait_for(self.on_verify_page(), 4):
                waited = await self.wait_verify()
        except (asyncio.TimeoutError, StepError) as e:            # đang in thì trang không trả lời: không phải trang xác minh
            if isinstance(e, StepError):
                raise
        except Exception:
            pass                                                  # thẻ tự đóng sau khi in
        finally:
            self.page = keep
        st = getattr(getattr(pop, "ghn_resp", None), "status", 200)
        return f"Trang phiếu in của GHN báo lỗi {st}" if st >= 400 and not waited else ""

    async def _print_behind(self, btn):
        """Bấm nút in nhưng giữ lại địa chỉ phiếu in mà trang định bật ra, rồi mở địa chỉ đó ở thẻ phía sau (thẻ tự in như cũ).
        Trang bật phiếu theo cách khác thì dùng luôn thẻ trang tự bật. Nút in chỉ bấm ĐÚNG 1 lần. -> thẻ phiếu in."""
        sh = _SHARED[self.worker]
        seen = set(self.ctx.pages)
        await self.page.evaluate("""() => {
            window.__ghnUrl = null;
            const W = window, abs = u => new URL(String(u), location.href).href, web = u => /^https?:/i.test(u);
            if (!W.__ghnOpen) { W.__ghnOpen = W.open; W.__ghnClick = HTMLAnchorElement.prototype.click; }
            const take = u => { W.__ghnUrl = abs(u); };
            W.open = function (u, ...r) {                         // 1) window.open(địa chỉ)  2) window.open('') rồi gán địa chỉ
                const s = String(u || ''), blank = !s || s === 'about:blank';
                if (W.__ghnUrl !== null || !blank && !web(abs(s))) return W.__ghnOpen.call(W, u, ...r);
                if (!blank) take(s);
                let real = null;
                const loc = { get href() { return W.__ghnUrl || 'about:blank'; }, set href(v) { take(v); },
                              assign: take, replace: take, toString() { return this.href; } };
                return { closed: false, close() { this.closed = true; }, focus() {}, blur() {}, print() {}, postMessage() {},
                         addEventListener() {}, removeEventListener() {}, opener: W,
                         get location() { return loc; }, set location(v) { take(v); },
                         get document() { real = real || W.__ghnOpen.call(W, ''); return real.document; } };
            };
            const link = a => a && a.target === '_blank' && web(a.href) && W.__ghnUrl === null;
            HTMLAnchorElement.prototype.click = function () { link(this) ? take(this.href) : W.__ghnClick.call(this); };   // 3) thẻ <a>
            W.__ghnLink = e => { const a = e.target.closest && e.target.closest('a');
                                 if (link(a)) { e.preventDefault(); take(a.href); } };
            document.addEventListener('click', W.__ghnLink, true); }""")

        async def restore():
            with contextlib.suppress(Exception):
                await self.page.evaluate("""() => { if (!window.__ghnOpen) return;
                    window.open = window.__ghnOpen; HTMLAnchorElement.prototype.click = window.__ghnClick;
                    document.removeEventListener('click', window.__ghnLink, true); }""")
        try:
            await btn.click()
            t0 = time.time()
            while time.time() - t0 < int(20 * speed()[0]):
                new = [x for x in self.ctx.pages if x not in seen]
                if new:                                          # trang tự bật thẻ theo cách khác -> dùng luôn thẻ đó
                    await restore()
                    return new[0]
                url = await self.page.evaluate("window.__ghnUrl")
                if url:
                    await restore()                              # đã có địa chỉ -> trả lại window.open gốc
                    pop = await new_tab_behind(self.worker)
                    sh["tabs"].add(pop)
                    pop.ghn_behind = True
                    await pop.add_init_script("addEventListener('beforeprint', () => { window.__ghnIn = 1; });"
                                              "addEventListener('afterprint', () => { window.__ghnIn = 2; });")
                    with contextlib.suppress(PWTimeout):
                        pop.ghn_resp = await pop.goto(url, referer=self.page.url, wait_until="commit", timeout=20000)
                    return pop
                await asyncio.sleep(0.1)
            raise PWTimeout("khong thay phieu in")
        except BaseException:
            await restore()
            raise

    @on_tab("lm")
    async def print_codes(self, codes, a5=False, setup=False):
        """Dán mã vào ô, bấm In nhiệt (hoặc In A5). Lastmile mở tab phiếu in và tab đó TỰ GỌI lệnh in:
          - chạy thường (--kiosk-printing): in thẳng ra máy in đã chọn, không hộp thoại;
          - setup=True (cửa sổ hiện rõ): hiện hộp In để admin chọn máy in + bấm Print 1 lần (trình duyệt nhớ).
        -> {"printed": bool, "bad": {mã: lý do}, "msgs": [...]}"""
        box = await self.open_print_page()
        self.at("dán mã vận đơn vào ô In phiếu")
        await box.click()                                     # phải bấm vào ô mới dán được
        await box.fill("")
        await self.page.keyboard.insert_text("\n".join(codes))
        await asyncio.sleep(0.5)
        btn = self.page.get_by_role("button", name=S.BTN_PRINT_A5 if a5 else S.BTN_PRINT_80).first
        await btn.wait_for(state="visible")
        for _ in range(20):                                   # nút sáng lên sau khi có mã
            if await btn.is_enabled():
                break
            await asyncio.sleep(0.25)
        self.at("bấm In nhiệt (80×80)" if not a5 else "bấm In A5")
        errs_before = await self.page_errors()
        printed, bad, msgs, slip_err, spool = False, {}, [], "", {"state": "none", "why": ""}
        import procs
        watch = None if setup else procs.PrintWatch(PROFILES[self.worker])
        self.final_clicked = True                             # từ đây không tự chạy lại cả lệnh -> khỏi in 2 lần
        try:
            if self.shared and not setup:                     # in ở thẻ phía sau, cửa sổ bot không nhảy lên trước
                pop = await self._print_behind(btn)
            else:
                async with self.ctx.expect_page(timeout=int(20000 * speed()[0])) as pinfo:
                    await btn.click()
                pop = await pinfo.value
            self.at("chờ tab phiếu in in xong" if not setup else "chờ admin chọn máy in và bấm Print")
            closed = asyncio.Event()
            pop.on("close", lambda *_: closed.set())
            try:
                await pop.wait_for_load_state("domcontentloaded", timeout=20000)
            except Exception:
                pass
            if setup:   # hộp In đang mở -> đợi tới khi admin bấm Print (hoặc Cancel), tối đa 5 phút
                try:
                    await asyncio.wait_for(pop.evaluate("1"), 300)
                except Exception:
                    pass
                await asyncio.sleep(15)                         # giữ thêm 15 giây cho chắc (lưu máy in, kiểm tra lại)
            else:
                slip_err = await self._check_slip(pop)
                # kiosk: tab tự in; đợi gửi xong sang máy in (tab có thể tự đóng = bình thường)
                try:
                    await asyncio.wait_for(closed.wait(), 6)
                except asyncio.TimeoutError:
                    pass
                t0 = time.time()                               # máy in chậm: chờ lệnh in đi hẳn rồi mới đóng thẻ (tối đa 20 giây)
                while not pop.is_closed() and getattr(pop, "ghn_behind", False) and time.time() - t0 < 14:
                    with contextlib.suppress(Exception):
                        if await asyncio.wait_for(pop.evaluate("window.__ghnIn !== 1"), 1.5):
                            break                              # 1 = đang in dở; trang không gọi in hoặc đã in xong -> thôi chờ
                    await asyncio.sleep(0.5)
                if not slip_err and watch:
                    self.at("chờ máy in nhận lệnh")
                    spool = await asyncio.to_thread(watch.result)
            printed = not slip_err
            if slip_err:
                msgs.append(slip_err)
            if not pop.is_closed():
                try:
                    await pop.close()
                except Exception:
                    pass
        except PWTimeout:
            msgs.append("Lastmile không mở trang phiếu in")
        finally:
            if watch:
                watch.stop()
        await asyncio.sleep(0.8)
        try:                                                  # đơn không hợp lệ: bảng lỗi / thông báo trên trang
            for row in await self.page.locator("tr").all_inner_texts():
                line = " ".join(row.split())
                if S.INVALID_RE.search(line):
                    for c in codes:
                        if c in line.upper():
                            bad[c] = re.sub(re.escape(c), "", line, flags=re.I).strip(" -|:") or "Mã đơn hàng không hợp lệ"
            for e in await self.page_errors():
                if e not in errs_before:
                    msgs.append(e)
            for t in await self.page.locator(S.TOAST).all_inner_texts():
                t = " ".join(t.split())
                if t and t not in msgs:
                    msgs.append(t)
        except Exception:
            pass
        await self.close_modals()
        if setup and printed:
            os.makedirs(PROFILES[self.worker], exist_ok=True)
            with open(os.path.join(PROFILES[self.worker], ".ghn_printer_ready"), "w") as f:
                f.write(time.strftime("%Y-%m-%d %H:%M:%S"))
        return {"printed": printed, "bad": bad, "msgs": msgs, "spool": spool}

    async def _order_modal(self, code, again=False):
        """Bấm vào ô "Nhập mã ĐH" -> dán mã -> BẤM nút kính lúp -> chờ hộp "ĐƠN HÀNG <mã>" hiện với dữ liệu mới.
        -> hộp đó, hoặc None nếu không ra."""
        p = self.page
        box = p.locator(S.TOP_SEARCH).first
        reuse = (self.shared and not again and p.url.startswith(S.BASE + "/lastmile") and await box.is_visible()
                 and not await self.on_verify_page() and await self._clean())
        if not reuse:
            self._force = True                                 # trang lạ / tra lần 1 không ra -> tải lại
            try:
                await self.open_assign()
            finally:
                self._force = False
        self.at("tra mã ở ô tìm kiếm trên cùng")
        n = self.net.done if self.shared else 0
        await box.click()
        await box.fill(code)
        btn = box.locator("xpath=following::button[1]")       # nút kính lúp ngay cạnh ô "Nhập mã ĐH"
        self.at("bấm nút tìm kiếm (kính lúp)")
        try:
            await btn.click(timeout=5000)
        except Exception:
            await box.press("Enter")
        modal = p.locator(S.MODAL).filter(has_text=re.compile(rf"ĐƠN HÀNG\s*{re.escape(code)}", re.I))
        try:
            await modal.last.wait_for(state="visible", timeout=int(20000 * speed()[0]))
        except PWTimeout:                                      # không ra hộp đơn hàng -> chụp màn hình như cũ
            if reuse:                                          # thẻ treo lâu có thể hết phiên -> tải lại, tra lại 1 lần
                return await self._order_modal(code, again=True)
            return None
        if self.shared:
            await self.net.new_data(n)                         # chờ dữ liệu mới, không đọc lại hộp của lần tra trước
        await asyncio.sleep(1)
        return modal.last

    async def _receiver(self, md):
        """Tên + SĐT đang hiện trong hộp đơn hàng -> {"name", "phone", "code"} (chưa bấm con mắt thì là *******)."""
        return await md.evaluate("""(root, names) => {
            const all = [...root.querySelectorAll('*')], out = {};
            for (const [key, label] of Object.entries(names)) {
                const i = all.findIndex(e => !e.children.length && (e.textContent || '').trim().replace(/:$/, '') === label);
                if (i < 0) { out[key] = ''; continue; }
                const v = all.slice(i + 1).find(e => e.matches('p[class*="_text_"]')) || all[i].nextElementSibling;
                out[key] = v ? (v.innerText || '').trim().split('\\n')[0].trim() : '';
            }
            return out; }""", {"name": S.SDT_NAME, "phone": S.SDT_PHONE, "code": "Mã đơn hàng"})

    async def _find_eye(self, md):
        """Con mắt cạnh mục 'Thông tin người nhận hàng' trong hộp đơn hàng, None nếu không có."""
        h = await md.evaluate_handle("""(root, [title, paths]) => {
            const all = [...root.querySelectorAll('*')];
            const t = all.filter(e => (e.textContent || '').trim() === title).pop();
            if (!t) return null;
            const eye = s => [...s.querySelectorAll('path')].some(p => paths.some(x => (p.getAttribute('d') || '').startsWith(x)))
                             || /(^|[ -])eye/.test((s.getAttribute('data-icon') || '') + ' ' + (s.getAttribute('class') || ''));
            return all.slice(all.indexOf(t)).find(e => e.tagName.toLowerCase() === 'svg' && eye(e)) || null;
        }""", [S.SDT_GROUP, S.SDT_EYES])
        return h.as_element()

    async def _click_eye(self, md, soft=False):
        """Bấm chuột trái vào con mắt. -> False nếu không thấy con mắt.
        2.8.4: KHÔNG dùng el.click(): nó đòi con mắt đứng yên qua nhiều khung hình, mà cửa sổ bot nằm ở desktop khác thì
        Chromium vẽ rất chậm -> quá giờ. Ở đây tự xem vị trí theo giây rồi bấm chuột thật vào giữa con mắt.
        soft=True (lần thử 2): gửi thẳng lệnh bấm vào con mắt, không cần toạ độ."""
        last, el = None, None
        for _ in range(16):                                       # tối đa ~3 giây chờ hộp trượt ra xong
            el = await self._find_eye(md)
            if el is None:
                return False
            try:
                box = await el.evaluate("""e => { e.scrollIntoView({block: 'center', behavior: 'instant'});
                    const r = e.getBoundingClientRect(); return [r.x, r.y, r.width, r.height].map(Math.round); }""")
            except Exception:                                     # trang vừa vẽ lại con mắt -> tìm lại
                box = None
            if box and box == last:
                break
            last = box
            await asyncio.sleep(0.2)
        if not soft and last and last[2] and last[3]:
            x, y = last[0] + last[2] / 2, last[1] + last[3] / 2
            on_top = await el.evaluate("""(e, [x, y]) => { const t = document.elementFromPoint(x, y);
                return !!t && (e.contains(t) || t.contains(e)); }""", [x, y])
            if on_top:
                await self.page.mouse.click(x, y)
                return True
        await el.dispatch_event("click")
        return True

    @on_tab("lm")
    async def order_phone(self, code):
        """/sdt (kho, quản trị): mở hộp đơn hàng -> bấm con mắt -> đọc Tên + SĐT người nhận -> che lại, đóng hộp.
        KHÔNG chụp ảnh, KHÔNG ghi số điện thoại vào nhật ký. -> {"name","phone"} hoặc {"err"}"""
        self.private = True
        md = await self._order_modal(code)
        if md is None:
            return {"err": "Không mở được đơn này – mã sai hoặc Lastmile không trả kết quả"}
        hidden = lambda r: not r["phone"] or "*" in r["phone"]

        async def until(want_hidden, sec):
            t0, r = time.time(), None
            while time.time() - t0 < sec:
                await asyncio.sleep(0.3)
                last, r = r, await self._receiver(md)
                if hidden(r) == want_hidden and r == last:        # 2 lần đọc liền giống nhau mới tin
                    return r
            return None
        try:
            r = await self._receiver(md)
            if r["code"] and code.upper() not in r["code"].upper():
                return {"err": "Lastmile hiện nhầm đơn khác – bot đã dừng, thử lại giúp mình"}
            if not hidden(r):                                     # đang lộ sẵn: che rồi mở lại để chắc là số của đơn này
                await self._click_eye(md)
                await until(True, 4)
            for lan in range(2):
                self.at(f"bấm con mắt xem SĐT đơn {code}")
                if not await self._click_eye(md, soft=lan > 0):
                    return {"err": "Không thấy con mắt ở mục 'Thông tin người nhận hàng'"}
                r = await until(False, 6)
                if r:
                    break
                if not hidden(await self._receiver(md)):
                    break
            if not r or hidden(r):
                return {"err": "Đã bấm con mắt nhưng SĐT vẫn bị che (***) – tài khoản bot có thể không có quyền xem"}
            return {"name": r["name"], "phone": r["phone"]}
        finally:                                                  # che lại rồi đóng hộp: ảnh /kt, ảnh báo lỗi không lộ số
            with contextlib.suppress(Exception):
                if not hidden(await self._receiver(md)):
                    await self._click_eye(md)
            with contextlib.suppress(Exception):
                await self.close_modals()

    @on_tab("lm")
    async def check_order(self, code):
        """Lệnh /kt: mở hộp "ĐƠN HÀNG <mã>" -> đọc trạng thái -> bấm tab LỊCH SỬ THAO TÁC -> chụp hộp.
        -> {"shot": ảnh, "status": trạng thái | None}"""
        md = await self._order_modal(code)
        if md is None:                                            # không ra hộp đơn hàng -> chụp màn hình như cũ
            await asyncio.sleep(1)
            return {"shot": await self.shot(f"kt_{code}"), "status": None}
        status = None
        try:   # ô nhãn "Trạng thái…" -> lấy chữ ở ô bên cạnh (hoặc phần còn lại của dòng)
            status = await md.evaluate(r"""(root) => {
                for (const el of root.querySelectorAll('*')) {
                  const t = (el.innerText || '').trim();
                  if (!/^Trạng thái( đơn hàng| vận hành| đơn| hiện tại)?\s*:?$/i.test(t) || el.children.length) continue;
                  let v = el.nextElementSibling && el.nextElementSibling.innerText;
                  if (!v && el.parentElement) v = el.parentElement.innerText.replace(t, '');
                  v = (v || '').trim().split('\n')[0].trim();
                  if (v) return v;
                }
                const m = (root.innerText || '').match(/Trạng thái[^:\n]{0,25}:\s*([^\n\t]+)/i);
                return m ? m[1].trim() : null; }""")
            status = " ".join(status.split())[:80] if status else None
        except Exception:
            pass
        self.at("bấm tab LỊCH SỬ THAO TÁC")
        try:
            await md.get_by_role("tab", name=re.compile(r"LỊCH SỬ THAO TÁC", re.I)).first.click(timeout=5000)
            try:
                await md.locator("tbody tr").first.wait_for(timeout=10000)
            except PWTimeout:
                pass
            await asyncio.sleep(1)
        except Exception:
            pass
        path = os.path.join(SHOTS, f"{time.strftime('%Y%m%d_%H%M%S')}_kt_{code}.png")
        try:
            await md.locator(".ant-modal-content").first.screenshot(path=path, timeout=8000)
            shot = path
        except Exception:
            shot = await self.shot(f"kt_{code}")
        await self.close_modals()
        return {"shot": shot, "status": status}

    def _front(self):
        """Đưa cửa sổ trình duyệt của luồng này lên trước màn hình (Windows)."""
        with contextlib.suppress(Exception):
            import procs
            procs.show_front(procs.profile_pids([PROFILES[self.worker]]))

    def _keep_front(self, times=4):
        async def run():
            for _ in range(times):
                await asyncio.to_thread(self._front)
                await asyncio.sleep(2.5)
        return asyncio.create_task(run())

    async def _banner(self, text, color, button=False):
        """Dải chữ ở đáy trang (không che ô đăng nhập), có thể kèm nút 'Xong – đóng ngay'."""
        with contextlib.suppress(Exception):
            await self.page.evaluate("""([t, c, b]) => {
                let d = document.getElementById('ghnbot-banner');
                if (!d) { d = document.createElement('div'); d.id = 'ghnbot-banner';
                  d.style.cssText = 'position:fixed;bottom:0;left:0;right:0;z-index:2147483647;padding:10px 16px;' +
                    'pointer-events:none;font:600 16px Segoe UI,sans-serif;color:#fff;display:flex;gap:16px;' +
                    'align-items:center;justify-content:center;box-shadow:0 -2px 8px rgba(0,0,0,.3)';
                  document.documentElement.appendChild(d); }
                d.style.background = c;
                d.innerHTML = '';
                const s = document.createElement('span'); s.textContent = t; d.appendChild(s);
                if (b) { const k = document.createElement('button'); k.textContent = 'Xong – đóng ngay';
                  k.style.cssText = 'font:600 14px Segoe UI;padding:6px 14px;border:0;border-radius:6px;' +
                    'cursor:pointer;pointer-events:auto';
                  k.onclick = () => { window.__ghnbot_done = true; k.textContent = 'Đang đóng…'; };
                  d.appendChild(k); }
            }""", [text, color, button])

    async def _done_clicked(self):
        with contextlib.suppress(Exception):
            return bool(await self.page.evaluate("() => !!window.__ghnbot_done"))
        return False

    def _closed(self):
        try:
            return self.page.is_closed() or not self.ctx.pages
        except Exception:
            return True

    async def wait_manual_login(self, minutes=5, grace=15):
        """Chờ người dùng đăng nhập (xem _wait_login). Riêng lúc này cửa sổ được phép hiện lên trước."""
        FRONT_OK[self.worker] = True
        try:
            return await self._wait_login(minutes, grace)
        finally:
            FRONT_OK.pop(self.worker, None)

    async def _wait_login(self, minutes=5, grace=15):
        """Mở trang để người dùng tự đăng nhập (tài khoản + Authenticator + OTP). Cửa sổ nổi lên trước màn hình.
        Đăng nhập xong: tự đóng sau `grace` giây, hoặc bấm "Xong – đóng ngay", hoặc người dùng tự bấm X.
        -> True (đã đăng nhập) | False (hết giờ) | "closed" (đóng cửa sổ khi bot chưa kịp thấy đăng nhập)."""
        p = self.page
        await p.goto(S.ASSIGN_URL)
        end = time.time() + minutes * 60
        t_max = time.time() + (minutes + VERIFY_MINUTES) * 60
        st = {"ok_since": None, "last_nav": 0.0, "verify": False}
        w = self.worker
        front_task = self._keep_front()
        with contextlib.suppress(Exception):
            await p.bring_to_front()

        async def logged_in():
            if await p.get_by_text(S.TAB_ADD_FAST).first.is_visible():
                return True
            st["verify"] = await self.on_verify_page()
            if st["verify"]:                         # người dùng đang xác minh: không tải lại, không chèn gì vào trang
                return False
            url = p.url or ""
            # đã vào Lastmile nhưng đang ở trang khác (trang chủ, DS chuyến đi…) -> mở trang Gán đơn để xác nhận
            if "/lastmile" in url and "login" not in url.lower() and time.time() - st["last_nav"] > 10:
                st["last_nav"] = time.time()
                await p.goto(S.ASSIGN_URL, wait_until="domcontentloaded")
                await asyncio.sleep(2)
                return await p.get_by_text(S.TAB_ADD_FAST).first.is_visible()
            return False

        try:
            while time.time() < end or st["ok_since"]:
                if self._closed():                       # người dùng bấm X
                    return True if st["ok_since"] else "closed"
                try:
                    ok = await logged_in()
                except Exception:
                    if self._closed():
                        return True if st["ok_since"] else "closed"
                    ok = False
                if ok:
                    st["ok_since"] = st["ok_since"] or time.time()
                    if self.shared:                      # đăng nhập ngay trên cửa sổ treo: xong là dùng luôn, không đóng
                        with contextlib.suppress(Exception):
                            await p.evaluate("document.getElementById('ghnbot-banner')?.remove()")
                        return True
                    left = int(grace - (time.time() - st["ok_since"]))
                    if left <= 0 or await self._done_clicked():
                        await self._banner(f"✅ Luồng {w}: đăng nhập thành công – đang đóng cửa sổ…", "#2FA36B")
                        await asyncio.sleep(1)
                        return True
                    await self._banner(f"✅ GHN-BOT – Luồng {w}: đăng nhập THÀNH CÔNG. Tự đóng sau {left} giây "
                                       "(hoặc bấm X).", "#2FA36B", button=True)
                else:
                    st["ok_since"] = None                # bị đăng xuất / đang đổi tài khoản -> chờ tiếp
                    if st["verify"] and time.time() < t_max:
                        end = max(end, time.time() + 120)    # xác minh xong vẫn còn đủ giờ để đăng nhập
                        await asyncio.sleep(2)
                        continue
                    if time.time() >= end:
                        break
                    await self._banner(f"GHN-BOT – ĐĂNG NHẬP LUỒNG {w}: nhập tài khoản, Authenticator và OTP "
                                       f"(còn {int((end - time.time()) // 60) + 1} phút)", "#121414")
                await asyncio.sleep(2)
            return False
        finally:
            front_task.cancel()

    @on_tab("lm")
    async def printer_setup(self, code=None, minutes=10):
        """Cài máy in cho luồng này: mở trang In phiếu A5/trả (cửa sổ hiện rõ, KHÔNG in thẳng).
        Có mã đơn -> bot dán mã + bấm In nhiệt, hộp In hiện ra: người dùng chọn máy in (HPRT) + Print.
        Không mã -> người dùng tự dán mã, bấm In nhiệt, chọn máy in, Print. Xong bấm X đóng cửa sổ.
        -> True nếu đã có lần in (hộp In đã mở)."""
        w = self.worker
        front_task = self._keep_front()
        printed = {"v": False}
        self.ctx.on("page", lambda pg: printed.__setitem__("v", True))     # tab phiếu in mở ra = đã bấm In
        try:
            await self.open_print_page()
            if code:
                await self._banner(f"GHN-BOT – CÀI MÁY IN LUỒNG {w}: hộp In sắp hiện ra – chọn máy in "
                                   "(vd HPRT LPQ80) rồi bấm Print.", "#2E7F79")
                r = await self.print_codes([code], setup=True)
                return bool(r.get("printed"))
            end = time.time() + minutes * 60
            while time.time() < end and not self._closed():
                await self._banner(
                    f"GHN-BOT – CÀI MÁY IN LUỒNG {w}: dán 1 mã đơn → In nhiệt → chọn máy in (HPRT) → Print. "
                    "Xong bấm X đóng cửa sổ." if not printed["v"] else
                    f"✅ Luồng {w}: đã mở hộp In. Chọn máy in + Print xong thì bấm X đóng cửa sổ.",
                    "#2E7F79" if not printed["v"] else "#2FA36B")
                await asyncio.sleep(2)
            return printed["v"]
        finally:
            front_task.cancel()
            if printed["v"]:
                os.makedirs(PROFILES[w], exist_ok=True)
                with open(os.path.join(PROFILES[w], ".ghn_printer_ready"), "w") as f:
                    f.write(time.strftime("%Y-%m-%d %H:%M:%S"))
