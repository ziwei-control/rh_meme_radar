#!/usr/bin/env python3
"""
RH-Chain Meme 雷达 · 定时扫描推送脚本
每 2 小时跑一次全量扫描，有 TRADE_CANDIDATE 就推送告警到 QQ
"""

import sys
import json
import asyncio
from pathlib import Path
from datetime import datetime

sys.path.insert(0, str(Path(__file__).parent))
from rh_meme_radar import (
    ObservePool, full_scan, generate_report, TokenInfo,
    OBSERVE_POOL_FILE
)

HISTORY_FILE = Path(__file__).parent / "candidate_history.json"


def load_history() -> dict:
    if HISTORY_FILE.exists():
        try:
            return json.loads(HISTORY_FILE.read_text())
        except:
            pass
    return {"alerted": {}}


def save_history(data: dict):
    HISTORY_FILE.write_text(json.dumps(data, indent=2, ensure_ascii=False))


def format_summary(candidates, observes, rejects) -> str:
    """生成精简版总结报告"""
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    lines = []
    lines.append(f"🐱 RH-Chain Meme 雷达 · {now}")
    lines.append(f"━━━━━━━━━━━━━━━━━━━━━━━━━━")
    lines.append(f"📊 本次扫描：候选 {len(candidates)} · 观察 {len(observes)} · 拒绝 {len(rejects)}")
    lines.append("")

    if candidates:
        lines.append("🚀 TRADE_CANDIDATE 候选标的：")
        for t in candidates:
            lines.append(f"  • {t.symbol} ({t.name})")
            lines.append(f"    💰 ${t.price_usd} | FDV ${t.fdv:,.0f} | 24h {t.change_24h:+.1f}%")
            lines.append(f"    📜 {t.address}")
        lines.append("")

    if observes:
        lines.append(f"👀 观察池新增/更新 {len(observes)} 个，Top 5：")
        top_obs = sorted(observes, key=lambda x: x.fdv, reverse=True)[:5]
        for t in top_obs:
            lines.append(f"  • {t.symbol:12} ${t.price_usd:12}  FDV ${t.fdv:>10,.0f}  24h {t.change_24h:>+7.2f}%  待补:{len(t.observe_reasons)}")
        if len(observes) > 5:
            lines.append(f"  ... 还有 {len(observes)-5} 个")
        lines.append("")

    pool = ObservePool()
    lines.append(f"📋 观察池总数：{len(pool.tokens)}")
    lines.append("")
    lines.append("⚠️ 仅研究参考，不构成投资建议；Meme币极高风险，多数归零")

    return "\n".join(lines)


async def main():
    pool = ObservePool()
    history = load_history()

    candidates, observes, rejects = await full_scan(pool)

    # 检查是否有新的候选（之前没告警过的）
    new_candidates = []
    for t in candidates:
        if t.address not in history.get("alerted", {}):
            new_candidates.append(t)
            history["alerted"][t.address] = {
                "symbol": t.symbol,
                "first_alert": datetime.now().isoformat(),
            }

    save_history(history)

    # 输出完整报告
    summary = format_summary(candidates, observes, rejects)
    print(summary)

    if new_candidates:
        print("\n" + "=" * 60)
        print(f"🔥 新增 {len(new_candidates)} 个 TRADE_CANDIDATE 详细报告：")
        print("=" * 60)
        for t in new_candidates:
            print(generate_report(t))
            print()

    return candidates, observes, rejects


if __name__ == "__main__":
    asyncio.run(main())
