#!/usr/bin/env python3
"""
RH-Chain Meme 早期捕获雷达 · 独立运行版
纯 Python，不依赖 AI，定时自动扫描 + 日志 + 告警文件输出

运行方式:
    python3 rh_radar_daemon.py            # 前台运行
    python3 rh_radar_daemon.py &          # 后台运行
    nohup python3 rh_radar_daemon.py &    # 守护进程

输出:
    logs/radar.log          运行日志
    logs/alerts.txt         TRADE_CANDIDATE 告警记录
    observe_pool.json       观察池数据
    candidate_history.json  候选历史
"""

import os
import sys
import json
import time
import asyncio
import logging
from pathlib import Path
from datetime import datetime, timedelta

SCRIPT_DIR = Path(__file__).parent
LOG_DIR = SCRIPT_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)

OBSERVE_POOL_FILE = SCRIPT_DIR / "observe_pool.json"
ALERT_FILE = LOG_DIR / "alerts.txt"
HISTORY_FILE = SCRIPT_DIR / "candidate_history.json"

# SOCKS5 代理 (韩国)
PROXY = "socks5://127.0.0.1:1080"

# 链信息
CHAIN_ROBINHOOD = "robinhood"
CHAIN_ID_GOPLUS = "4663"

# ============ 第一层：合约安全硬阈值 ============
MAX_BUY_TAX = 1.0
MAX_SELL_TAX = 1.0

# ============ 第二层：链上基本面阈值 ============
MIN_FDV = 50_000
MAX_FDV = 2_000_000
MIN_LIQ = 15_000
MAX_AGE_HOURS = 14 * 24
MIN_AGE_HOURS = 1
MIN_24H_VOLUME = 50_000
MIN_BUY_SELL_RATIO = 0.52
MAX_TOP10_HOLD = 30

# ============ 第三层：叙事关键词 ============
NARRATIVE_KEYWORDS = [
    "robinhood", "rh ", "vlad", "tenev", "cash", "cat",
    "meme", "dog", "coin", "chain"
]

# ============ 运行配置 ============
SCAN_INTERVAL_SEC = 2 * 3600  # 每2小时扫一次
SEARCH_KEYWORDS = ["robinhood", "rh", "meme", "cat", "dog", "cash", "wagie"]

# 日志配置
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(LOG_DIR / "radar.log", encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ]
)
log = logging.getLogger("rh_radar")


# ─────────────────────────────────────────────
# 数据结构
# ─────────────────────────────────────────────
class TokenInfo:
    def __init__(self):
        self.symbol = ""
        self.name = ""
        self.address = ""
        self.chain = CHAIN_ROBINHOOD
        self.price_usd = 0.0
        self.fdv = 0.0
        self.liquidity_usd = 0.0
        self.volume_24h = 0.0
        self.volume_6h = 0.0
        self.volume_1h = 0.0
        self.change_24h = 0.0
        self.change_6h = 0.0
        self.change_1h = 0.0
        self.age_hours = 0.0
        self.pair_address = ""
        self.dex_id = ""
        self.buy_count_24h = 0
        self.sell_count_24h = 0
        self.website = ""
        self.twitter = ""
        self.telegram = ""

        # 安全
        self.is_open_source = False
        self.is_proxy = False
        self.is_mintable = False
        self.is_honeypot = False
        self.has_blacklist = False
        self.buy_tax = 999.0
        self.sell_tax = 999.0
        self.transfer_pausable = False
        self.can_take_back_ownership = False
        self.owner_percent = 100.0
        self.lp_burned = False
        self.holder_count = 0
        self.top10_hold_percent = 100.0
        self.creator_address = ""

        # 结果
        self.level = "REJECT"
        self.reject_reasons = []
        self.observe_reasons = []


# ─────────────────────────────────────────────
# HTTP 工具 (用 curl 走代理，最稳定)
# ─────────────────────────────────────────────
def http_get_json(url: str, params: dict = None) -> dict:
    """用 curl + SOCKS5 代理请求 JSON，避免 Python 代理库的坑"""
    import subprocess
    import urllib.parse

    if params:
        qs = urllib.parse.urlencode(params)
        url = f"{url}?{qs}"

    try:
        result = subprocess.run(
            ["curl", "-s", "--socks5-hostname", "127.0.0.1:1080",
             "--connect-timeout", "10", "-m", "20", url],
            capture_output=True, text=True, timeout=25
        )
        if result.returncode != 0:
            log.warning(f"curl 失败: {result.stderr[:100]}")
            return {}
        text = result.stdout.strip()
        if not text:
            return {}
        return json.loads(text)
    except subprocess.TimeoutExpired:
        log.warning(f"请求超时: {url[:60]}")
        return {}
    except json.JSONDecodeError:
        log.warning(f"JSON 解析失败: {url[:60]}")
        return {}
    except Exception as e:
        log.error(f"HTTP 请求异常: {e}")
        return {}


# ─────────────────────────────────────────────
# 数据源：DexScreener
# ─────────────────────────────────────────────
def fetch_dexscreener_search(query: str) -> list:
    url = f"https://api.dexscreener.com/latest/dex/search?q={query}"
    data = http_get_json(url)
    pairs = data.get("pairs", []) or []
    rh_pairs = [p for p in pairs if p.get("chainId") == CHAIN_ROBINHOOD]
    log.info(f"DS [{query}] {len(pairs)} 对 → RH链 {len(rh_pairs)} 对")
    return rh_pairs


def fetch_dexscreener_token(address: str) -> dict:
    url = f"https://api.dexscreener.com/latest/dex/tokens/{address}"
    data = http_get_json(url)
    pairs = data.get("pairs", []) or []
    if not pairs:
        return {}
    rh_pairs = [p for p in pairs if p.get("chainId") == CHAIN_ROBINHOOD]
    if not rh_pairs:
        return {}
    return max(rh_pairs, key=lambda p: p.get("liquidity", {}).get("usd", 0) or 0)


# ─────────────────────────────────────────────
# 数据源：GoPlus 安全检测
# ─────────────────────────────────────────────
def fetch_goplus_security(address: str) -> dict:
    url = f"https://api.gopluslabs.io/api/v1/token_security/{CHAIN_ID_GOPLUS}"
    data = http_get_json(url, {"contract_addresses": address})
    result = data.get("result", {}) or {}
    addr_lower = address.lower()
    for k, v in result.items():
        if k.lower() == addr_lower:
            return v
    if len(result) == 1:
        return list(result.values())[0]
    return {}


# ─────────────────────────────────────────────
# 数据解析
# ─────────────────────────────────────────────
def parse_pair(pair: dict) -> TokenInfo:
    t = TokenInfo()
    base = pair.get("baseToken", {}) or {}
    t.symbol = base.get("symbol", "") or ""
    t.name = base.get("name", "") or ""
    t.address = base.get("address", "") or ""
    t.chain = pair.get("chainId", "") or ""
    t.price_usd = float(pair.get("priceUsd", 0) or 0)
    t.fdv = float(pair.get("fdv", 0) or 0)
    liq = pair.get("liquidity", {}) or {}
    t.liquidity_usd = float(liq.get("usd", 0) or 0)
    vol = pair.get("volume", {}) or {}
    t.volume_24h = float(vol.get("h24", 0) or 0)
    t.volume_6h = float(vol.get("h6", 0) or 0)
    t.volume_1h = float(vol.get("h1", 0) or 0)
    chg = pair.get("priceChange", {}) or {}
    t.change_24h = float(chg.get("h24", 0) or 0)
    t.change_6h = float(chg.get("h6", 0) or 0)
    t.change_1h = float(chg.get("h1", 0) or 0)
    t.pair_address = pair.get("pairAddress", "") or ""
    t.dex_id = pair.get("dexId", "") or ""
    txns = pair.get("txns", {}) or {}
    h24 = txns.get("h24", {}) or {}
    t.buy_count_24h = int(h24.get("buys", 0) or 0)
    t.sell_count_24h = int(h24.get("sells", 0) or 0)
    created = pair.get("pairCreatedAt", 0)
    if created:
        t.age_hours = (time.time() * 1000 - created) / 3600000
    info = pair.get("info", {}) or {}
    sites = info.get("websites", []) or []
    if sites:
        t.website = sites[0].get("url", "") or ""
    socials = info.get("socials", []) or []
    for s in socials:
        st = s.get("type", "")
        if st == "twitter":
            t.twitter = s.get("url", "") or ""
        elif st == "telegram":
            t.telegram = s.get("url", "") or ""
    return t


def apply_security(t: TokenInfo, sec: dict):
    if not sec:
        return
    t.is_open_source = str(sec.get("is_open_source", "0")) == "1"
    t.is_proxy = str(sec.get("is_proxy", "0")) == "1"
    t.is_mintable = str(sec.get("is_mintable", "0")) == "1"
    t.is_honeypot = str(sec.get("is_honeypot", "0")) == "1"
    t.has_blacklist = str(sec.get("is_blacklisted", "0")) == "1"
    t.transfer_pausable = str(sec.get("transfer_pausable", "0")) == "1"
    t.can_take_back_ownership = str(sec.get("can_take_back_ownership", "0")) == "1"
    try:
        t.buy_tax = float(sec.get("buy_tax", 999) or 999)
        t.sell_tax = float(sec.get("sell_tax", 999) or 999)
        t.owner_percent = float(sec.get("owner_percent", 100) or 100)
    except:
        pass
    t.holder_count = int(sec.get("holder_count", 0) or 0)
    t.creator_address = sec.get("creator_address", "") or ""
    holders = sec.get("holders", []) or []
    if holders:
        top10 = 0.0
        for h in holders[:10]:
            try:
                top10 += float(h.get("percent", 0) or 0)
            except:
                pass
        t.top10_hold_percent = top10
    lp_holders = sec.get("lp_holders", []) or []
    locked = 0.0
    for h in lp_holders:
        if str(h.get("is_locked", "0")) == "1":
            try:
                locked += float(h.get("percent", 0) or 0)
            except:
                pass
    t.lp_burned = locked > 30


# ─────────────────────────────────────────────
# 四层筛选核心
# ─────────────────────────────────────────────
def scan_token(t: TokenInfo) -> str:
    t.reject_reasons = []
    t.observe_reasons = []

    # L1: 合约安全硬过滤
    safe = True
    if not t.is_open_source:
        t.reject_reasons.append("未开源")
        safe = False
    if t.is_mintable:
        t.reject_reasons.append("可增发")
        safe = False
    if t.is_honeypot:
        t.reject_reasons.append("蜜罐")
        safe = False
    if t.has_blacklist:
        t.reject_reasons.append("有黑名单")
        safe = False
    if t.transfer_pausable:
        t.reject_reasons.append("可暂停转账")
        safe = False
    if t.can_take_back_ownership:
        t.reject_reasons.append("可撤所有权")
        safe = False
    if t.buy_tax > MAX_BUY_TAX:
        t.reject_reasons.append(f"买税{t.buy_tax:.1f}%")
        safe = False
    if t.sell_tax > MAX_SELL_TAX:
        t.reject_reasons.append(f"卖税{t.sell_tax:.1f}%")
        safe = False
    if t.is_proxy:
        t.reject_reasons.append("代理合约")
        safe = False

    if not safe:
        t.level = "REJECT"
        return "REJECT"

    # L2: 链上基本面
    fund_ok = True

    if not (MIN_FDV <= t.fdv <= MAX_FDV):
        t.observe_reasons.append(f"FDV ${t.fdv:,.0f}")
        fund_ok = False

    if t.age_hours < MIN_AGE_HOURS:
        t.reject_reasons.append(f"上线仅{t.age_hours:.1f}h")
        t.level = "REJECT"
        return "REJECT"
    if t.age_hours > MAX_AGE_HOURS:
        t.observe_reasons.append(f"上线{t.age_hours:.0f}h超期")
        fund_ok = False

    if t.liquidity_usd < MIN_LIQ:
        t.observe_reasons.append(f"流动性${t.liquidity_usd:,.0f}")
        fund_ok = False

    if t.volume_24h < MIN_24H_VOLUME:
        t.observe_reasons.append(f"24h量${t.volume_24h:,.0f}")
        fund_ok = False

    total_tx = t.buy_count_24h + t.sell_count_24h
    if total_tx > 0:
        ratio = t.buy_count_24h / total_tx
        if ratio < MIN_BUY_SELL_RATIO:
            t.observe_reasons.append(f"买卖比{ratio:.2f}")
            fund_ok = False

    if t.top10_hold_percent > MAX_TOP10_HOLD:
        t.observe_reasons.append(f"前10占{t.top10_hold_percent:.0f}%")
        fund_ok = False

    if 0 < t.holder_count < 200:
        t.observe_reasons.append(f"持币{t.holder_count}地址")
        fund_ok = False

    if not fund_ok:
        t.level = "OBSERVE"
        return "OBSERVE"

    # L3: 叙事
    text = f"{t.name} {t.symbol} {t.website} {t.twitter}".lower()
    has_social = bool(t.twitter or t.telegram)
    has_narr = any(kw in text for kw in NARRATIVE_KEYWORDS)

    if not has_social:
        t.observe_reasons.append("无社交")
    if not has_narr:
        t.observe_reasons.append("叙事弱")

    # L4: 技术校验 (多周期动量)
    tech_ok = False
    if t.change_24h > 0 and t.change_6h > 0:
        if -10 < t.change_1h < 20:
            tech_ok = True
        else:
            t.observe_reasons.append(f"1h波动{t.change_1h:+.0f}%")
    else:
        t.observe_reasons.append("趋势未确认")

    if has_social and has_narr and tech_ok:
        t.level = "TRADE_CANDIDATE"
        return "TRADE_CANDIDATE"
    else:
        t.level = "OBSERVE"
        return "OBSERVE"


# ─────────────────────────────────────────────
# 报告生成
# ─────────────────────────────────────────────
def generate_report(t: TokenInfo) -> str:
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    lines = []

    if t.level == "TRADE_CANDIDATE":
        lines.append("###########################")
        lines.append("⚠️ ALERT：TRADE_CANDIDATE")
        lines.append("###########################")
        lines.append("")
        lines.append("⚠️风险1：仅筛选达标，不保证上涨，仍有Rug/归零风险")
        lines.append("⚠️风险2：必须等放量确认K线，禁止左侧抄底")
        lines.append("⚠️风险3：仓位≤1%，止损-15%")
        lines.append("")

    lines.append(f"===== RH Meme 扫描报告｜{now} =====")
    lines.append(f"名称: {t.name} ({t.symbol})")
    lines.append(f"合约: {t.address}")
    lines.append(f"上线: {t.age_hours:.1f}h  |  DEX: {t.dex_id}")
    lines.append(f"价格: ${t.price_usd}  |  FDV: ${t.fdv:,.0f}")
    lines.append(f"流动性: ${t.liquidity_usd:,.0f}  |  持币: {t.holder_count:,}地址")
    lines.append(f"涨跌: 24h {t.change_24h:+.2f}% | 6h {t.change_6h:+.2f}% | 1h {t.change_1h:+.2f}%")
    lines.append(f"24h量: ${t.volume_24h:,.0f}  买{t.buy_count_24h}/卖{t.sell_count_24h}")
    lines.append(f"安全: 开源{'✓' if t.is_open_source else '✗'} 增发{'✗' if t.is_mintable else '✓'} 蜜罐{'✗' if t.is_honeypot else '✓'} 税{t.buy_tax:.0f}/{t.sell_tax:.0f}%")
    lines.append(f"社交: {'有' if (t.twitter or t.telegram) else '无'}  |  LP锁: {'有' if t.lp_burned else '无/未知'}")
    lines.append(f"官网: {t.website or '无'}")
    lines.append(f"Twitter: {t.twitter or '无'}")
    lines.append(f"TG: {t.telegram or '无'}")

    if t.reject_reasons:
        lines.append(f"\n❌ REJECT: {', '.join(t.reject_reasons)}")
    if t.observe_reasons:
        lines.append(f"\n⚠️ 待补: {', '.join(t.observe_reasons)}")

    lines.append("")
    if t.level == "TRADE_CANDIDATE":
        lines.append(">> 🚀 候选盯盘，等放量确认")
    elif t.level == "OBSERVE":
        lines.append(">> 👀 观察中")
    else:
        lines.append(">> 🗑️ 丢弃")
    lines.append("=" * 42)
    return "\n".join(lines)


# ─────────────────────────────────────────────
# 观察池
# ─────────────────────────────────────────────
class ObservePool:
    def __init__(self):
        self.tokens = {}
        self._load()

    def _load(self):
        if OBSERVE_POOL_FILE.exists():
            try:
                data = json.loads(OBSERVE_POOL_FILE.read_text(encoding="utf-8"))
                self.tokens = data.get("tokens", {})
            except:
                pass

    def save(self):
        OBSERVE_POOL_FILE.write_text(
            json.dumps({"tokens": self.tokens, "updated": datetime.now().isoformat()},
                       indent=2, ensure_ascii=False),
            encoding="utf-8"
        )

    def add(self, t: TokenInfo):
        if t.address in self.tokens:
            self.tokens[t.address]["last_seen"] = datetime.now().isoformat()
            self.tokens[t.address]["level"] = t.level
        else:
            self.tokens[t.address] = {
                "symbol": t.symbol,
                "name": t.name,
                "address": t.address,
                "first_seen": datetime.now().isoformat(),
                "last_seen": datetime.now().isoformat(),
                "level": t.level,
                "fdv": t.fdv,
            }
            log.info(f"观察池+ {t.symbol} ({t.address[:12]}...)")
        self.save()

    def remove(self, addr: str, reason: str = ""):
        if addr in self.tokens:
            s = self.tokens[addr].get("symbol", "?")
            del self.tokens[addr]
            log.info(f"观察池- {s}: {reason}")
            self.save()

    def has(self, addr: str) -> bool:
        return addr in self.tokens

    def __len__(self):
        return len(self.tokens)


# ─────────────────────────────────────────────
# 历史告警（防重复）
# ─────────────────────────────────────────────
def load_history() -> dict:
    if HISTORY_FILE.exists():
        try:
            return json.loads(HISTORY_FILE.read_text(encoding="utf-8"))
        except:
            pass
    return {"alerted": {}}


def save_history(d: dict):
    HISTORY_FILE.write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")


def write_alert(content: str):
    """写入告警文件（追加）"""
    with open(ALERT_FILE, "a", encoding="utf-8") as f:
        f.write(content + "\n\n")
    log.info(f"🚨 告警已写入 alerts.txt")


# ─────────────────────────────────────────────
# 全量扫描
# ─────────────────────────────────────────────
def full_scan(pool: ObservePool):
    log.info("=" * 50)
    log.info("🚀 RH Meme 雷达 · 全量扫描启动")
    log.info("=" * 50)

    # 收集所有交易对
    all_pairs = []
    for kw in SEARCH_KEYWORDS:
        pairs = fetch_dexscreener_search(kw)
        all_pairs.extend(pairs)
        time.sleep(0.5)

    # 去重
    seen = set()
    unique = []
    for p in all_pairs:
        addr = (p.get("baseToken") or {}).get("address", "")
        if addr and addr not in seen:
            seen.add(addr)
            unique.append(p)

    log.info(f"去重后 {len(unique)} 个代币，开始检测...")

    candidates = []
    observes = []
    rejects = 0

    for i, pair in enumerate(unique):
        addr = (pair.get("baseToken") or {}).get("address", "")
        sym = (pair.get("baseToken") or {}).get("symbol", "?")

        # 粗筛：FDV 差太远的直接跳过
        fdv = float(pair.get("fdv", 0) or 0)
        if fdv > MAX_FDV * 2 or fdv < MIN_FDV / 2:
            rejects += 1
            continue

        t = parse_pair(pair)
        sec = fetch_goplus_security(t.address)
        apply_security(t, sec)
        scan_token(t)

        if t.level == "TRADE_CANDIDATE":
            candidates.append(t)
            log.info(f"[{i+1}/{len(unique)}] 🚀 {sym}")
        elif t.level == "OBSERVE":
            observes.append(t)
            pool.add(t)
            log.info(f"[{i+1}/{len(unique)}] 👀 {sym}")
        else:
            rejects += 1
            log.debug(f"[{i+1}/{len(unique)}] ✗ {sym}")

        time.sleep(0.3)

    # 清理过期
    now = datetime.now()
    to_remove = []
    for addr, info in pool.tokens.items():
        fs = info.get("first_seen", "")
        if fs:
            try:
                age = (now - datetime.fromisoformat(fs)).total_seconds() / 86400
                if age > 14:
                    to_remove.append((addr, "超14天窗口"))
            except:
                pass
    for addr, reason in to_remove:
        pool.remove(addr, reason)

    log.info("=" * 50)
    log.info(f"完成：🚀{len(candidates)}  👀{len(observes)}  ✗{rejects}  池:{len(pool)}")
    log.info("=" * 50)
    return candidates, observes, rejects


# ─────────────────────────────────────────────
# 主循环
# ─────────────────────────────────────────────
def run_once():
    pool = ObservePool()
    history = load_history()

    candidates, observes, rejects = full_scan(pool)

    # 汇总输出
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    summary = f"📊 {now} 扫描结果: 候选{len(candidates)} 观察{len(observes)} 拒绝{rejects} 池{len(pool)}"
    log.info(summary)

    # 新候选告警
    new_candidates = []
    for t in candidates:
        if t.address not in history.get("alerted", {}):
            new_candidates.append(t)
            history["alerted"][t.address] = {
                "symbol": t.symbol,
                "first_alert": datetime.now().isoformat(),
            }
    save_history(history)

    if new_candidates:
        alert_header = f"\n{'#'*50}\n🚨 新增 {len(new_candidates)} 个 TRADE_CANDIDATE · {now}\n{'#'*50}\n"
        alert_body = "\n\n".join(generate_report(t) for t in new_candidates)
        write_alert(alert_header + alert_body)
        print(alert_header + alert_body)

    # 观察池 top 5
    if observes:
        top = sorted(observes, key=lambda x: x.fdv, reverse=True)[:5]
        print(f"\n👀 观察池 Top5 (共{len(observes)}个更新):")
        for t in top:
            print(f"  {t.symbol:12} ${t.price_usd:12}  FDV${t.fdv:>10,.0f}  24h{t.change_24h:>+7.1f}%  待补:{len(t.observe_reasons)}")

    return candidates, observes, rejects


def main():
    log.info("🐱 RH Meme 雷达守护进程启动")
    log.info(f"扫描间隔: {SCAN_INTERVAL_SEC//3600}h  |  搜索词: {SEARCH_KEYWORDS}")
    log.info(f"日志目录: {LOG_DIR}")

    while True:
        try:
            run_once()
        except Exception as e:
            log.error(f"扫描异常: {e}", exc_info=True)

        log.info(f"休眠 {SCAN_INTERVAL_SEC//60} 分钟...")
        time.sleep(SCAN_INTERVAL_SEC)


if __name__ == "__main__":
    # 第一个参数 "once" = 只跑一次
    if len(sys.argv) > 1 and sys.argv[1] == "once":
        run_once()
    else:
        main()
