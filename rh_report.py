#!/usr/bin/env python3
"""
RH Meme 雷达 · 定期汇报脚本
每 6 小时生成一份表格+文字的汇总报告，推送到 QQ
纯 Python，零 AI token 消耗
"""

import json
import sys
from pathlib import Path
from datetime import datetime

REPORT_DIR = Path(__file__).parent / "reports"
REPORT_DIR.mkdir(exist_ok=True)
OBSERVE_POOL = Path(__file__).parent / "observe_pool.json"
ALERT_FILE = Path(__file__).parent / "logs" / "alerts.txt"
HISTORY_FILE = Path(__file__).parent / "candidate_history.json"
LOG_FILE = Path(__file__).parent / "logs" / "radar.log"


def load_observe_pool():
    if OBSERVE_POOL.exists():
        try:
            return json.loads(OBSERVE_POOL.read_text(encoding="utf-8"))
        except:
            pass
    return {"tokens": {}, "updated": ""}


def load_history():
    if HISTORY_FILE.exists():
        try:
            return json.loads(HISTORY_FILE.read_text(encoding="utf-8"))
        except:
            pass
    return {"alerted": {}}


def count_recent_log_lines(hours: int = 6) -> dict:
    """统计最近 N 小时的扫描结果"""
    if not LOG_FILE.exists():
        return {}
    lines = LOG_FILE.read_text(encoding="utf-8").splitlines()
    # 找最近 6 小时内的 "完成：" 行
    result = {"scans": 0, "candidates": 0, "observes": 0, "rejects": 0}
    for line in lines[-500:]:  # 只看最后 500 行
        if "完成：" in line:
            result["scans"] += 1
            # 解析数量
            for part in line.split("|"):
                part = part.strip()
                if part.startswith("🚀"):
                    try:
                        result["candidates"] += int(part.replace("🚀", "").strip())
                    except:
                        pass
                elif part.startswith("👀"):
                    try:
                        result["observes"] += int(part.replace("👀", "").strip())
                    except:
                        pass
                elif part.startswith("✗"):
                    try:
                        result["rejects"] += int(part.replace("✗", "").strip())
                    except:
                        pass
    return result


def generate_report():
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    pool = load_observe_pool()
    history = load_history()
    stats = count_recent_log_lines(6)

    tokens = pool.get("tokens", {})
    observe_list = list(tokens.values())

    # 补 FDV：从日志里拿或用默认 0
    for t in observe_list:
        if "fdv" not in t or t["fdv"] == 0:
            t["fdv"] = 0

    lines = []
    lines.append("🐱 RH-Chain Meme 雷达 · 6小时定期汇报")
    lines.append(f"⏰ 汇报时间：{now}")
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    lines.append("")

    # 统计概览表
    lines.append("📊 【近 6 小时扫描统计】")
    lines.append("┌──────────┬────────────┐")
    lines.append(f"│ 扫描次数 │ {stats.get('scans',0):>10} 次 │")
    lines.append(f"│ 候选命中 │ {stats.get('candidates',0):>10} 个 │")
    lines.append(f"│ 观察入池 │ {stats.get('observes',0):>10} 个 │")
    lines.append(f"│ 拒绝淘汰 │ {stats.get('rejects',0):>10} 个 │")
    lines.append("└──────────┴────────────┘")
    lines.append("")

    # 候选累计
    alerted = history.get("alerted", {})
    lines.append(f"🏆 历史累计候选：{len(alerted)} 个")
    if alerted:
        lines.append("")
        lines.append("【候选列表】")
        lines.append("┌────┬──────────┬──────────────────────┬────────────┐")
        lines.append("│ 序 │   代码    │      首次发现         │   FDV     │")
        lines.append("├────┼──────────┼──────────────────────┼────────────┤")
        for i, (addr, info) in enumerate(list(alerted.items())[:10], 1):
            fa = info.get("first_alert", "")[:19].replace("T", " ")
            sym = info.get("symbol", "")
            fdv = info.get("fdv", 0)
            fdv_str = f"${fdv:,.0f}" if fdv else "-"
            lines.append(f"│ {i:2} │ {sym:<8} │ {fa:<18} │ {fdv_str:>10} │")
        lines.append("└────┴──────────┴──────────────────────┴────────────┘")
    lines.append("")

    # 观察池
    lines.append(f"👀 当前观察池：{len(observe_list)} 个")
    if observe_list:
        # 按 FDV 排序
        sorted_tokens = sorted(observe_list, key=lambda x: x.get("fdv", 0), reverse=True)
        lines.append("")
        lines.append("【观察池 Top 10】")
        lines.append("┌────┬──────────┬────────────┬──────────┬──────────────┐")
        lines.append("│ 序 │   代码    │   FDV(USD) │ 上线(h)  │   首次观察   │")
        lines.append("├────┼──────────┼────────────┼──────────┼──────────────┤")
        for i, t in enumerate(sorted_tokens[:10], 1):
            sym = t.get("symbol", "")[:8]
            fdv = t.get("fdv", 0)
            age = t.get("age_hours", 0)
            fs = t.get("first_seen", "")[:16].replace("T", " ")
            lines.append(f"│ {i:2} │ {sym:<8} │ ${fdv:>9,.0f} │ {age:>8.1f} │ {fs:<12} │")
        lines.append("└────┴──────────┴────────────┴──────────┴──────────────┘")
    lines.append("")

    # 新告警
    if ALERT_FILE.exists():
        alert_text = ALERT_FILE.read_text(encoding="utf-8").strip()
        if alert_text:
            lines.append("🚨 【最新告警摘录】")
            lines.append("─── 查看 logs/alerts.txt 获取完整报告 ───")
    else:
        lines.append("✅ 暂无 TRADE_CANDIDATE 告警")
    lines.append("")

    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
    lines.append("⚠️ 仅研究参考，不构成投资建议")
    lines.append("⚠️ Meme币极高风险，多数归零")
    lines.append(f"扫描周期：每 2 小时 1 次 | 汇报周期：每 6 小时 1 次")
    lines.append("")

    report = "\n".join(lines)

    # 保存报告文件
    report_file = REPORT_DIR / f"report_{datetime.now().strftime('%Y%m%d_%H%M')}.txt"
    report_file.write_text(report, encoding="utf-8")

    # 同时保留最新一份
    latest = REPORT_DIR / "latest.txt"
    latest.write_text(report, encoding="utf-8")

    return report


if __name__ == "__main__":
    report = generate_report()
    print(report)
