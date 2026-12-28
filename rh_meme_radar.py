#!/usr/bin/env python3
"""
RH-Chain Meme 早期捕获雷达系统
基于豆包策略文档 + 元宝 phase0_pipeline + 千文 cashcat-monitor 整合
四层筛选：合约安全 → 链上基本面 → 叙事 → 多周期技术
"""

import os
import json
import time
import asyncio
import aiohttp
from aiohttp_socks import ProxyConnector
from datetime import datetime, timedelta
from pathlib import Path
from dataclasses import dataclass, field, asdict
from typing import Optional, List, Dict, Tuple
import logging

# ─────────────────────────────────────────────
# 0. 配置
# ─────────────────────────────────────────────
ROOT = Path(__file__).parent
OBSERVE_POOL_FILE = ROOT / "observe_pool.json"
SCAN_HISTORY_FILE = ROOT / "scan_history.json"

# 链信息
CHAIN_ROBINHOOD = "robinhood"
CHAIN_ID_GOPLUS = "4663"

# SOCKS5 代理 (韩国)
PROXY = "socks5://127.0.0.1:1080"

# ============ 第一层：合约安全硬阈值 ============
MAX_BUY_TAX = 1.0      # 买入税 ≤1%
MAX_SELL_TAX = 1.0     # 卖出税 ≤1%

# ============ 第二层：链上基本面阈值 ============
MIN_FDV = 50_000        # 最低 FDV $5万
MAX_FDV = 2_000_000     # 最高 FDV $200万
MIN_LIQ = 15_000        # 最低流动性 $1.5万
MAX_AGE_HOURS = 14*24   # 上线 ≤14天
MIN_AGE_HOURS = 1       # 上线 ≥1小时（跳过60分钟刷量）
MIN_24H_VOLUME = 50_000 # 24h成交量 ≥ $5万
MIN_BUY_SELL_RATIO = 0.52  # 买卖比 ≥ 0.52
MAX_TOP10_HOLD = 30     # 前10持仓(剔除池子) ≤30%

# ============ 第三层：叙事条件 ============
NARRATIVE_KEYWORDS = [
    "robinhood", "rh ", "vlad", "tenev", "cash", "cat",
    "meme", "dog", "cat", "coin", "chain"
]

# ============ 观察池复盘 ============
REVIEW_INTERVAL_H = 4

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%m-%d %H:%M"
)
log = logging.getLogger("rh_radar")


# ─────────────────────────────────────────────
# 1. 数据结构
# ─────────────────────────────────────────────
@dataclass
class TokenInfo:
    """代币完整信息"""
    symbol: str = ""
    name: str = ""
    address: str = ""
    chain: str = CHAIN_ROBINHOOD
    price_usd: float = 0
    fdv: float = 0
    liquidity_usd: float = 0
    volume_24h: float = 0
    volume_6h: float = 0
    volume_1h: float = 0
    change_24h: float = 0
    change_6h: float = 0
    change_1h: float = 0
    age_hours: float = 0
    pair_address: str = ""
    dex_id: str = ""
    buy_count_24h: int = 0
    sell_count_24h: int = 0
    website: str = ""
    twitter: str = ""
    telegram: str = ""

    # 合约安全
    is_open_source: bool = False
    is_proxy: bool = False
    is_mintable: bool = False
    is_honeypot: bool = False
    has_blacklist: bool = False
    buy_tax: float = 999
    sell_tax: float = 999
    transfer_pausable: bool = False
    can_take_back_ownership: bool = False
    owner_percent: float = 100
    lp_burned: bool = False
    holder_count: int = 0
    top10_hold_percent: float = 100
    creator_address: str = ""

    # 分级结果
    level: str = "REJECT"   # REJECT / OBSERVE / TRADE_CANDIDATE
    reject_reasons: List[str] = field(default_factory=list)
    observe_reasons: List[str] = field(default_factory=list)


# ─────────────────────────────────────────────
# 2. 数据源：DexScreener API
# ─────────────────────────────────────────────
def _session():
    """创建带代理的 aiohttp session"""
    connector = ProxyConnector.from_url(PROXY)
    return aiohttp.ClientSession(connector=connector)


async def fetch_dexscreener_pairs(query: str = "robinhood") -> List[dict]:
    """从 DexScreener 搜索交易对"""
    url = f"https://api.dexscreener.com/latest/dex/search?q={query}"
    try:
        async with _session() as session:
            async with session.get(url, timeout=15) as resp:
                data = await resp.json()
                pairs = data.get("pairs", []) or []
                # 只保留 Robinhood 链
                rh_pairs = [p for p in pairs if p.get("chainId") == CHAIN_ROBINHOOD]
                log.info(f"DexScreener [{query}] 返回 {len(pairs)} 对，RH链 {len(rh_pairs)} 对")
                return rh_pairs
    except Exception as e:
        log.error(f"DexScreener [{query}] 请求失败: {e}")
        return []


async def fetch_dexscreener_token(token_address: str) -> Optional[dict]:
    """获取单个代币的所有交易对，返回流动性最高的"""
    url = f"https://api.dexscreener.com/latest/dex/tokens/{token_address}"
    try:
        async with _session() as session:
            async with session.get(url, timeout=15) as resp:
                data = await resp.json()
                pairs = data.get("pairs", []) or []
                if not pairs:
                    return None
                rh_pairs = [p for p in pairs if p.get("chainId") == CHAIN_ROBINHOOD]
                if not rh_pairs:
                    return None
                best = max(rh_pairs, key=lambda p: p.get("liquidity", {}).get("usd", 0) or 0)
                return best
    except Exception as e:
        log.error(f"DexScreener token 失败: {e}")
        return None


# ─────────────────────────────────────────────
# 3. 数据源：GoPlus 安全检测
# ─────────────────────────────────────────────
async def fetch_goplus_security(token_address: str) -> dict:
    """从 GoPlus 获取合约安全信息"""
    url = f"https://api.gopluslabs.io/api/v1/token_security/{CHAIN_ID_GOPLUS}"
    params = {"contract_addresses": token_address}
    try:
        async with _session() as session:
            async with session.get(url, params=params, timeout=15) as resp:
                data = await resp.json()
                result = data.get("result", {}) or {}
                token_key = token_address.lower()
                for k, v in result.items():
                    if k.lower() == token_key:
                        return v
                if len(result) == 1:
                    return list(result.values())[0]
                return {}
    except Exception as e:
        log.error(f"GoPlus 请求失败: {e}")
        return {}


# ─────────────────────────────────────────────
# 4. 四层筛选引擎
# ─────────────────────────────────────────────
def parse_pair_to_token(pair: dict) -> TokenInfo:
    """把 DexScreener pair 解析成 TokenInfo"""
    t = TokenInfo()
    base = pair.get("baseToken", {})
    t.symbol = base.get("symbol", "")
    t.name = base.get("name", "")
    t.address = base.get("address", "")
    t.chain = pair.get("chainId", "")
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
    t.pair_address = pair.get("pairAddress", "")
    t.dex_id = pair.get("dexId", "")
    txns = pair.get("txns", {}) or {}
    h24 = txns.get("h24", {}) or {}
    t.buy_count_24h = int(h24.get("buys", 0) or 0)
    t.sell_count_24h = int(h24.get("sells", 0) or 0)
    # 上线时间估算
    created = pair.get("pairCreatedAt", 0)
    if created:
        t.age_hours = (time.time() * 1000 - created) / 3600000
    # 社交信息
    info = pair.get("info", {}) or {}
    websites = info.get("websites", []) or []
    if websites:
        t.website = websites[0].get("url", "")
    socials = info.get("socials", []) or []
    for s in socials:
        if s.get("type") == "twitter":
            t.twitter = s.get("url", "")
        elif s.get("type") == "telegram":
            t.telegram = s.get("url", "")
    return t


def apply_security_data(t: TokenInfo, sec: dict) -> None:
    """把 GoPlus 安全数据填入 TokenInfo"""
    if not sec:
        return
    t.is_open_source = str(sec.get("is_open_source", "0")) == "1"
    t.is_proxy = str(sec.get("is_proxy", "0")) == "1"
    t.is_mintable = str(sec.get("is_mintable", "0")) == "1"
    t.is_honeypot = str(sec.get("is_honeypot", "0")) == "1"
    t.has_blacklist = str(sec.get("is_blacklisted", "0")) == "1"
    try:
        t.buy_tax = float(sec.get("buy_tax", 999) or 999)
        t.sell_tax = float(sec.get("sell_tax", 999) or 999)
    except:
        pass
    t.transfer_pausable = str(sec.get("transfer_pausable", "0")) == "1"
    t.can_take_back_ownership = str(sec.get("can_take_back_ownership", "0")) == "1"
    try:
        t.owner_percent = float(sec.get("owner_percent", 100) or 100)
    except:
        pass
    t.holder_count = int(sec.get("holder_count", 0) or 0)
    t.creator_address = sec.get("creator_address", "") or ""
    # 前10持仓
    holders = sec.get("holders", []) or []
    if holders:
        top10 = 0.0
        for h in holders[:10]:
            try:
                top10 += float(h.get("percent", 0) or 0)
            except:
                pass
        t.top10_hold_percent = top10
    # LP 锁仓
    lp_holders = sec.get("lp_holders", []) or []
    locked_ratio = 0.0
    for h in lp_holders:
        if str(h.get("is_locked", "0")) == "1":
            try:
                locked_ratio += float(h.get("percent", 0) or 0)
            except:
                pass
    t.lp_burned = locked_ratio > 30


def scan_new_meme(t: TokenInfo) -> str:
    """
    四层筛选核心函数
    返回: REJECT / OBSERVE / TRADE_CANDIDATE
    """
    t.reject_reasons = []
    t.observe_reasons = []

    # ===== 第一层：合约安全硬过滤 =====
    safe_pass = True
    if not t.is_open_source:
        t.reject_reasons.append("合约未开源")
        safe_pass = False
    if t.is_mintable:
        t.reject_reasons.append("可增发(mint)")
        safe_pass = False
    if t.is_honeypot:
        t.reject_reasons.append("蜜罐风险")
        safe_pass = False
    if t.has_blacklist:
        t.reject_reasons.append("有黑名单权限")
        safe_pass = False
    if t.transfer_pausable:
        t.reject_reasons.append("可暂停转账")
        safe_pass = False
    if t.can_take_back_ownership:
        t.reject_reasons.append("可撤回所有权")
        safe_pass = False
    if t.buy_tax > MAX_BUY_TAX:
        t.reject_reasons.append(f"买入税过高({t.buy_tax:.1f}%)")
        safe_pass = False
    if t.sell_tax > MAX_SELL_TAX:
        t.reject_reasons.append(f"卖出税过高({t.sell_tax:.1f}%)")
        safe_pass = False
    if t.is_proxy:
        t.reject_reasons.append("代理合约(风险高)")
        safe_pass = False

    if not safe_pass:
        t.level = "REJECT"
        return "REJECT"

    # ===== 第二层：链上基本面过滤 =====
    fund_pass = True

    if not (MIN_FDV <= t.fdv <= MAX_FDV):
        t.observe_reasons.append(f"FDV ${t.fdv:,.0f} 不在范围(${MIN_FDV:,}-${MAX_FDV:,})")
        fund_pass = False

    if t.age_hours < MIN_AGE_HOURS:
        t.reject_reasons.append(f"上线不足{t.age_hours:.1f}h(跳过刷量期)")
        t.level = "REJECT"
        return "REJECT"
    if t.age_hours > MAX_AGE_HOURS:
        t.observe_reasons.append(f"上线{t.age_hours:.1f}h 超过14天窗口")
        fund_pass = False

    if t.liquidity_usd < MIN_LIQ:
        t.observe_reasons.append(f"流动性${t.liquidity_usd:,.0f} 不足")
        fund_pass = False

    if t.volume_24h < MIN_24H_VOLUME:
        t.observe_reasons.append(f"24h成交量${t.volume_24h:,.0f} 不足")
        fund_pass = False

    total_tx = t.buy_count_24h + t.sell_count_24h
    if total_tx > 0:
        buy_ratio = t.buy_count_24h / total_tx
        if buy_ratio < MIN_BUY_SELL_RATIO:
            t.observe_reasons.append(f"买卖比{buy_ratio:.2f} 偏低")
            fund_pass = False

    if t.top10_hold_percent > MAX_TOP10_HOLD:
        t.observe_reasons.append(f"前10持仓{t.top10_hold_percent:.1f}% 过高")
        fund_pass = False

    if t.holder_count > 0 and t.holder_count < 200:
        t.observe_reasons.append(f"持币地址{t.holder_count} 偏少")
        fund_pass = False

    if not fund_pass:
        t.level = "OBSERVE"
        return "OBSERVE"

    # ===== 第三层：叙事条件 =====
    narrative_pass = False
    text_blob = f"{t.name} {t.symbol} {t.website} {t.twitter}".lower()
    has_social = bool(t.twitter or t.telegram)
    has_narrative = any(kw in text_blob for kw in NARRATIVE_KEYWORDS)

    if has_social and has_narrative:
        narrative_pass = True
    elif has_social:
        t.observe_reasons.append("叙事关联性弱")
    else:
        t.observe_reasons.append("无官方社交账号")

    # ===== 第四层：技术校验（简化版） =====
    tech_pass = False
    if t.change_24h > 0 and t.change_6h > 0:
        if -10 < t.change_1h < 20:
            tech_pass = True
        else:
            t.observe_reasons.append(f"1h波动过大({t.change_1h:+.1f}%)")
    else:
        t.observe_reasons.append("趋势未确认(24h/6h不同时为正)")

    # ===== 最终分级 =====
    if narrative_pass and tech_pass:
        t.level = "TRADE_CANDIDATE"
        return "TRADE_CANDIDATE"
    else:
        t.level = "OBSERVE"
        return "OBSERVE"


# ─────────────────────────────────────────────
# 5. 标准化报告
# ─────────────────────────────────────────────
def generate_report(t: TokenInfo) -> str:
    """生成标准化扫描报告"""
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    lines = []

    if t.level == "TRADE_CANDIDATE":
        lines.append("###########################")
        lines.append("⚠️ ALERT：TRADE_CANDIDATE 候选标的出现")
        lines.append("###########################")
        lines.append("")
        lines.append("⚠️风险1：仅为筛选条件达标，不等于一定会上涨，仍有Rug、漏洞、归零风险")
        lines.append("⚠️风险2：必须等待【放量确认K线】，禁止左侧直接抄底")
        lines.append("⚠️风险3：严格执行仓位上限总资金≤1%，硬性止损-15%")
        lines.append("")

    lines.append(f"===== RH-CHAIN MEME 早期扫描报告｜{now} =====")
    lines.append("")
    lines.append("【标的基础信息】")
    lines.append(f"  代币名称：{t.name} ({t.symbol})")
    lines.append(f"  合约地址：{t.address}")
    lines.append(f"  链 ID：4663 (Robinhood Chain)")
    lines.append(f"  DEX：{t.dex_id} | 交易对：{t.pair_address}")
    lines.append(f"  上线时长：{t.age_hours:.1f} 小时")
    lines.append(f"  当前价格：${t.price_usd}")
    lines.append(f"  FDV/市值：${t.fdv:,.0f}")
    lines.append(f"  流动性：${t.liquidity_usd:,.0f}")
    lines.append(f"  持币地址数：{t.holder_count:,}")
    lines.append(f"  前10持仓占比：{t.top10_hold_percent:.1f}%")
    lines.append("")

    lines.append("【合约安全校验】")
    lines.append(f"  开源验证：{'✅' if t.is_open_source else '❌'}")
    lines.append(f"  可增发：{'❌' if t.is_mintable else '✅'}")
    lines.append(f"  蜜罐风险：{'❌' if t.is_honeypot else '✅'}")
    lines.append(f"  黑名单权限：{'❌' if t.has_blacklist else '✅'}")
    lines.append(f"  买入税/卖出税：{t.buy_tax:.1f}% / {t.sell_tax:.1f}%")
    lines.append(f"  可暂停转账：{'❌' if t.transfer_pausable else '✅'}")
    lines.append(f"  Owner占比：{t.owner_percent:.2f}%")
    lines.append(f"  LP锁仓：{'✅' if t.lp_burned else '⚠️ 未知/未锁'}")
    lines.append("")

    lines.append("【链上数据 & 量能】")
    lines.append(f"  24h涨跌：{t.change_24h:+.2f}%  |  6h：{t.change_6h:+.2f}%  |  1h：{t.change_1h:+.2f}%")
    lines.append(f"  24h成交量：${t.volume_24h:,.0f}  (6h ${t.volume_6h:,.0f} / 1h ${t.volume_1h:,.0f})")
    lines.append(f"  24h交易数：买 {t.buy_count_24h} / 卖 {t.sell_count_24h}")
    lines.append("")

    lines.append("【叙事 & 社交】")
    lines.append(f"  官网：{t.website or '无'}")
    lines.append(f"  Twitter：{t.twitter or '无'}")
    lines.append(f"  Telegram：{t.telegram or '无'}")
    lines.append("")

    if t.reject_reasons:
        lines.append("【REJECT 原因】")
        for r in t.reject_reasons:
            lines.append(f"  ❌ {r}")
        lines.append("")

    if t.observe_reasons:
        lines.append("【OBSERVE 待补条件】")
        for r in t.observe_reasons:
            lines.append(f"  ⚠️ {r}")
        lines.append("")

    lines.append("【最终结论】")
    if t.level == "TRADE_CANDIDATE":
        lines.append(">> 🚀 TRADE_CANDIDATE：候选盯盘，等待放量确认K线后小仓位试错")
    elif t.level == "OBSERVE":
        lines.append(">> 👀 OBSERVE：进入观察池，持续监控链上、社交、技术，不开仓")
    else:
        lines.append(">> 🗑️ REJECT：直接丢弃，不跟踪")
    lines.append("")
    lines.append("⚠️ 备注：筛选只提高概率，无法排除Rug、漏洞、行情归零风险。")
    lines.append("=" * 48)

    return "\n".join(lines)


# ─────────────────────────────────────────────
# 6. 观察池管理
# ─────────────────────────────────────────────
class ObservePool:
    """观察池：保存所有 OBSERVE 级别的标的，支持定时复盘"""

    def __init__(self):
        self.tokens: Dict[str, dict] = {}
        self.load()

    def load(self):
        if OBSERVE_POOL_FILE.exists():
            try:
                data = json.loads(OBSERVE_POOL_FILE.read_text())
                self.tokens = data.get("tokens", {})
                log.info(f"观察池已加载 {len(self.tokens)} 个标的")
            except Exception as e:
                log.error(f"观察池加载失败: {e}")

    def save(self):
        data = {
            "tokens": self.tokens,
            "updated_at": datetime.now().isoformat()
        }
        OBSERVE_POOL_FILE.write_text(json.dumps(data, indent=2, ensure_ascii=False))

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
                "age_hours": t.age_hours,
            }
            log.info(f"观察池新增: {t.symbol} ({t.address[:10]}...)")
        self.save()

    def remove(self, address: str, reason: str = ""):
        if address in self.tokens:
            sym = self.tokens[address].get("symbol", "?")
            del self.tokens[address]
            log.info(f"观察池移除: {sym} 原因: {reason}")
            self.save()

    def get_all_addresses(self) -> List[str]:
        return list(self.tokens.keys())


# ─────────────────────────────────────────────
# 7. 主扫描流程
# ─────────────────────────────────────────────
async def scan_single_token(token_address: str, pair_data: dict = None) -> Optional[TokenInfo]:
    """扫描单个代币"""
    try:
        if pair_data:
            t = parse_pair_to_token(pair_data)
        else:
            pair = await fetch_dexscreener_token(token_address)
            if not pair:
                return None
            t = parse_pair_to_token(pair)

        if not t.address:
            t.address = token_address

        sec = await fetch_goplus_security(t.address)
        apply_security_data(t, sec)
        scan_new_meme(t)
        return t
    except Exception as e:
        log.error(f"扫描代币失败 {token_address[:12]}...: {e}")
        return None


async def full_scan(pool: ObservePool) -> Tuple[List[TokenInfo], List[TokenInfo], List[TokenInfo]]:
    """全量扫描"""
    log.info("=" * 50)
    log.info("🚀 RH-Chain Meme 雷达 全量扫描启动")
    log.info("=" * 50)

    all_pairs = []
    for kw in ["robinhood", "rh", "meme", "cat", "dog"]:
        pairs = await fetch_dexscreener_pairs(kw)
        all_pairs.extend(pairs)
        await asyncio.sleep(1)

    seen = set()
    unique_pairs = []
    for p in all_pairs:
        addr = p.get("baseToken", {}).get("address", "")
        if addr and addr not in seen:
            seen.add(addr)
            unique_pairs.append(p)

    log.info(f"去重后共 {len(unique_pairs)} 个 RH 链代币，开始检测...")

    candidates = []
    observes = []
    rejects = []

    for i, pair in enumerate(unique_pairs):
        addr = pair.get("baseToken", {}).get("address", "")
        sym = pair.get("baseToken", {}).get("symbol", "?")

        fdv = float(pair.get("fdv", 0) or 0)
        if fdv > MAX_FDV * 2 or fdv < MIN_FDV / 2:
            t = parse_pair_to_token(pair)
            t.level = "REJECT"
            t.reject_reasons.append(f"FDV ${fdv:,.0f} 差距过大")
            rejects.append(t)
            continue

        log.info(f"[{i+1}/{len(unique_pairs)}] 检测 {sym} ({addr[:10]}...)")
        t = await scan_single_token(addr, pair)
        if not t:
            continue

        if t.level == "TRADE_CANDIDATE":
            candidates.append(t)
            log.info(f"  🚀 TRADE_CANDIDATE: {sym}")
        elif t.level == "OBSERVE":
            observes.append(t)
            pool.add(t)
            log.info(f"  👀 OBSERVE: {sym}")
        else:
            rejects.append(t)
            log.info(f"  ❌ REJECT: {sym}")

        await asyncio.sleep(0.5)

    # 过期清理
    now = datetime.now()
    to_remove = []
    for addr, info in pool.tokens.items():
        first_seen = info.get("first_seen", "")
        if first_seen:
            try:
                fs = datetime.fromisoformat(first_seen)
                age_days = (now - fs).total_seconds() / 86400
                if age_days > 14:
                    to_remove.append((addr, "超过14天窗口期"))
            except:
                pass
    for addr, reason in to_remove:
        pool.remove(addr, reason)

    log.info("=" * 50)
    log.info(f"扫描完成：🚀候选 {len(candidates)}  |  👀观察 {len(observes)}  |  ❌拒绝 {len(rejects)}")
    log.info("=" * 50)

    return candidates, observes, rejects


# ─────────────────────────────────────────────
# 8. 主入口
# ─────────────────────────────────────────────
async def main():
    pool = ObservePool()
    candidates, observes, rejects = await full_scan(pool)

    if candidates:
        print("\n" + "="*60)
        print(f"🏆 发现 {len(candidates)} 个 TRADE_CANDIDATE 候选标的")
        print("="*60)
        for t in candidates:
            print(generate_report(t))
            print()

    if observes:
        print(f"\n👀 观察池新增/更新 {len(observes)} 个，展示前 10 个：")
        for t in observes[:10]:
            print(f"  • {t.symbol:12} ${t.price_usd:12} FDV:${t.fdv:>12,.0f}  24h:{t.change_24h:>+7.2f}%  待补:{len(t.observe_reasons)}项")
        if len(observes) > 10:
            print(f"  ... 还有 {len(observes)-10} 个")

    print(f"\n📊 本次统计: 候选 {len(candidates)} | 观察 {len(observes)} | 拒绝 {len(rejects)}")
    print(f"📋 观察池总数: {len(pool.tokens)}")
    return candidates, observes, rejects


if __name__ == "__main__":
    asyncio.run(main())
