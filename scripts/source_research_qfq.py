"""Read-only qfq source research. Every HTTP response is serially archived."""
from pathlib import Path
from datetime import date
from decimal import Decimal, ROUND_HALF_EVEN
import argparse
import json
import re

from stock_ingest.config import Config
from stock_ingest.transport import Transport
from stock_ingest.providers import SinaProvider, BaoStockProvider
from stock_ingest.qfq import TencentQfqProvider


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "diagnostics" / "qfq-source-research"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=["pages", "endpoints", "newfactors", "samples", "chartjs", "analyze", "baosample", "sohucanvas", "sohukline", "sohusample"])
    args = parser.parse_args()
    config = Config.load(ROOT / "config.json")
    transport = Transport(OUT, delay=1, timeout=12, proxy_mode=config.http_proxy_mode)
    results = []
    if args.phase == "analyze":
        for symbol in ["sh.600000", "sz.000001", "bj.920000"]:
            key = symbol.replace(".", "")
            values = json.loads((OUT / (key + "-sample-values.json")).read_text(encoding="utf-8"))
            candidates = [json.loads(p.read_text(encoding="utf-8")) for p in (OUT / "raw").glob("*.json")]
            meta = sorted((m for m in candidates if m.get("url") == f"https://finance.sina.com.cn/realstock/company/{key}/qfq.js"), key=lambda m: m["retrieved_at"])[-1]
            body = (OUT / "raw" / (meta["raw_id"] + ".bin")).read_text(encoding="utf-8")
            assert body.startswith(f"var {key}qfq=")
            factor_data = json.JSONDecoder().raw_decode(body.split("=", 1)[1].strip())[0]
            factors = sorted((v["d"], Decimal(v["f"])) for v in factor_data["data"])
            calculated, precise = {}, {}
            for day, raw in values["sina_raw"].items():
                factor = [factor for factor_day, factor in factors if factor_day <= day][-1]
                precise[day] = {f: str(Decimal(v) / factor) for f, v in raw.items()}
                calculated[day] = {f: str(Decimal(v).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)) for f, v in precise[day].items()}
            values["sina_qfq_factor_research"] = calculated
            values["sina_qfq_precise_research"] = precise
            diffs = [{"day": day, "field": f, "sina": calculated[day][f], "tencent": values["tencent_qfq"][day][f],
                      "difference": str(Decimal(calculated[day][f])-Decimal(values["tencent_qfq"][day][f]))}
                     for day in sorted(set(calculated) & set(values["tencent_qfq"])) for f in ("open","high","low","close")
                     if Decimal(calculated[day][f]) != Decimal(values["tencent_qfq"][day][f])]
            summary = {"symbol":symbol,"factor_raw_id":meta["raw_id"],"factor_first":factor_data["data"][:3],
                       "days":len(calculated),"different_fields":len(diffs),"examples":diffs[:15],
                       "max_abs_difference":str(max((abs(Decimal(v["difference"])) for v in diffs),default=Decimal(0)))}
            results.append(summary)
            (OUT / (key + "-sample-values.json")).write_text(json.dumps(values, indent=2), encoding="utf-8")
            print(json.dumps(summary),flush=True)
        (OUT / "samples-comparison.json").write_text(json.dumps(results, indent=2),encoding="utf-8")
        transport.close()
        return
    if args.phase == "baosample":
        bao = BaoStockProvider(transport)
        try:
            for symbol in ["sh.600000", "sz.000001"]:
                params={"symbol":symbol,"start":"2026-06-01","end":"2026-06-05","frequency":"d","adjustflag":"2","fields":bao.fields}
                item={"symbol":symbol,"params":params}
                try:
                    rows=bao._execute("qfq_source_research",params,lambda bs: bao._rows(bs.query_history_k_data_plus(
                        symbol,bao.fields,start_date="2026-06-01",end_date="2026-06-05",frequency="d",adjustflag="2")))
                    item.update(rows=rows,raw_ids=bao.last_raw_ids)
                except Exception as exc:
                    item.update(error=type(exc).__name__,raw_ids=bao.last_raw_ids)
                results.append(item)
                (OUT / "bao-samples.json").write_text(json.dumps(results,indent=2),encoding="utf-8")
                print(json.dumps(item),flush=True)
        finally:
            bao.close()
            transport.close()
        return
    if args.phase == "samples":
        try:
            for symbol in ["sh.600000", "sz.000001", "bj.920000"]:
                item = {"symbol": symbol, "start": "2026-06-01", "end": "2026-09-30", "research_only": True}
                values = {}
                for label, provider in [("tencent_qfq", TencentQfqProvider(transport)), ("sina_raw", SinaProvider(transport))]:
                    try:
                        received = provider.fetch(symbol, date(2026, 6, 1), date(2026, 9, 30))
                        values[label] = {str(b.date): {f: str(getattr(b, f)) for f in ("open", "high", "low", "close")} for b in received.bars}
                        item[label] = {"rows": len(received.bars), "raw_ids": received.raw_ids, "metadata": received.metadata}
                    except Exception as exc:
                        item[label] = {"error": type(exc).__name__, "raw_id": getattr(exc, "raw_id", None)}
                key = symbol.replace(".", "")
                try:
                    body, raw_id = transport.get(f"https://finance.sina.com.cn/realstock/company/{key}/qfq.js")
                    text = body.decode("utf-8")
                    factor_data = json.JSONDecoder().raw_decode(text.split("=", 1)[1].strip())[0]
                    factors = sorted((v["d"], Decimal(v["f"])) for v in factor_data["data"])
                    item["sina_factor"] = {"raw_id": raw_id, "first_factors": factor_data["data"][:4]}
                    calculated = {}
                    for day, raw in values.get("sina_raw", {}).items():
                        eligible = [factor for factor_day, factor in factors if factor_day <= day]
                        if eligible:
                            factor = eligible[-1]
                            calculated[day] = {f: str((Decimal(v) / factor).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)) for f, v in raw.items()}
                    values["sina_qfq_factor_research"] = calculated
                    diffs = []
                    for day in sorted(set(calculated) & set(values.get("tencent_qfq", {}))):
                        for field in ("open", "high", "low", "close"):
                            sina, tencent = Decimal(calculated[day][field]), Decimal(values["tencent_qfq"][day][field])
                            if sina != tencent:
                                diffs.append({"day": day, "field": field, "sina": str(sina), "tencent": str(tencent), "difference": str(sina-tencent)})
                    item["comparison"] = {"common_days": len(set(calculated) & set(values.get("tencent_qfq", {}))),
                                          "different_fields": len(diffs), "examples": diffs[:12],
                                          "max_abs_difference": str(max((abs(Decimal(v["difference"])) for v in diffs), default=Decimal(0)))}
                except Exception as exc:
                    item["sina_factor"] = {"error": type(exc).__name__, "raw_id": getattr(exc, "raw_id", None)}
                (OUT / (key + "-sample-values.json")).write_text(json.dumps(values, indent=2), encoding="utf-8")
                results.append(item)
                (OUT / "samples.json").write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
                print(json.dumps(item, ensure_ascii=True), flush=True)
        finally:
            transport.close()
        return
    targets = [
        ("sina-fq-default", "https://vip.stock.finance.sina.com.cn/corp/go.php/vMS_FuQuanMarketHistory/stockid/600000.phtml", {"year": "2026", "jidu": "3"}),
        ("sina-fq-factor1", "https://vip.stock.finance.sina.com.cn/corp/go.php/vMS_FuQuanMarketHistory/stockid/600000.phtml", {"year": "2026", "jidu": "3", "factor": "1"}),
        ("sohu-history", "https://q.stock.sohu.com/cn/600000/lshq.shtml", None),
        ("akshare-sina", "https://raw.githubusercontent.com/akfamily/akshare/main/akshare/stock/stock_zh_a_sina.py", None),
        ("akshare-cons", "https://raw.githubusercontent.com/akfamily/akshare/main/akshare/stock/cons.py", None),
    ]
    if args.phase == "endpoints":
        targets = [
            ("sina-qianfuquan", "https://finance.sina.com.cn/realstock/company/sh600000/qianfuquan.js", None),
            ("sina-qfq", "https://finance.sina.com.cn/realstock/company/sh600000/qfq.js", None),
            ("sina-datas-k", "https://finance.sina.com.cn/sinafinancesdk/js/datas/k.js", None),
            ("sohu-main", "https://static.k.sohu.com/static/finance/pc/qstock/v0.0.10/js/main/main-1.4.7.min.js", None),
            ("sohu-hq-sec", "https://static.k.sohu.com/static/finance/pc/qstock/v0.0.10/js/main/hq_sec-1.4.min.js", None),
        ]
    if args.phase == "newfactors":
        targets = [
            ("sina-pqfq-sh600000", "https://finance.sina.com.cn/realstock/newcompany/sh600000/pqfq.js", None),
            ("sina-pqfq-sz000001", "https://finance.sina.com.cn/realstock/newcompany/sz000001/pqfq.js", None),
            ("sina-pqfq-bj920000", "https://finance.sina.com.cn/realstock/newcompany/bj920000/pqfq.js", None),
            ("sohu-realtime", "https://q.stock.sohu.com/cn/600000/index.shtml", None),
            ("sina-chart-k", "https://finance.sina.com.cn/sinafinancesdk/js/chart/k.js", None),
        ]
    if args.phase == "chartjs":
        targets = [
            ("sohu-hq", "https://static.k.sohu.com/static/finance/pc/qstock/v0.0.12/js/biz/hq-1.8.min.js", None),
            ("sina-h5k", "https://finance.sina.com.cn/sinafinancesdk/js/chart/h5k.js", None),
        ]
    if args.phase == "sohucanvas":
        targets = [("sohu-canvas", "https://static.k.sohu.com/static/finance/pc/qstock/v0.0.12/canvas.html", None)]
    if args.phase == "sohukline":
        targets = [("sohu-kline", "https://static.k.sohu.com/static/finance/pc/qstock/v0.0.12/js/biz/kline.min.js", None)]
    if args.phase == "sohusample":
        targets = [("sohu-sample-" + code, f"https://hq.stock.sohu.com/mkline/cn/{code[3:]}/cn_{code}-10_2.html", None)
                   for code in ("600000", "000001", "920000")]
    try:
        for label, url, params in targets:
            item = {"label": label, "url": url, "params": params}
            try:
                body, raw_id = transport.get(url, params=params, headers={"Referer": url})
                item.update(raw_id=raw_id, bytes=len(body))
                encoding = "utf-8" if label.startswith("akshare") or not label.startswith("sina-fq") else "gb18030"
                text = body.decode(encoding, errors="replace")
                (OUT / (label + ".txt")).write_text(text, encoding="utf-8")
                item["scripts"] = re.findall(r'<script[^>]*src=["\x27]([^"\x27]+)', text, re.I)
                item["matches"] = [line.strip()[:600] for line in text.splitlines()
                                   if any(token in line for token in ("复权", "factor", "hisHq", "FuQuan", "qfq", "hist_url"))][:40]
            except Exception as exc:
                item.update(error=type(exc).__name__, raw_id=getattr(exc, "raw_id", None))
            results.append(item)
            (OUT / (args.phase + ".json")).write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
            print(json.dumps(item, ensure_ascii=True), flush=True)
    finally:
        transport.close()


if __name__ == "__main__":
    main()
