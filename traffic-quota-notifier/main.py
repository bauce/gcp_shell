import os
import json
from datetime import datetime, timezone, timedelta
from collections import defaultdict
import requests
import functions_framework
import google.auth
from google.auth.transport.requests import Request as GoogleAuthRequest
from google.cloud import bigquery, storage

# ================= 环境变量与阈值配置 =================
PROJECT_ID = os.environ.get("PROJECT_ID", "adroit-crow-471613-m8")
BQ_TABLE = os.environ.get(
    "BQ_TABLE",
    "adroit-crow-471613-m8.billing_export.gcp_billing_export_v1_012E31_FBC6D9_B0C46F",
)
STATE_BUCKET = os.environ.get("STATE_BUCKET", "adroit-crow-traffic-state")
STATE_BLOB = "nic_and_billing_state.json"

TG_TOKEN = os.environ.get("TG_TOKEN", "")
TG_USER = str(os.environ.get("TG_USER", "434841373"))

QUOTA_GIB = 200.0               # 200 GiB 免费出站参考额度
STEP_PCT = 10.0                 # 流量每达到 10% 阶梯 (20 GiB) 提醒一次
FREE_TRAFFIC_GIB = 200.0        # 账单统计用 200 GiB 免费池
DAILY_REPORT_HOURS = (12, 22)   # 每天 UTC+8 中午 12:00、晚上 22:00 必推

# 常见服务参考免费额度（用于计算用量比例，可按实际账号层级微调）
FREE_QUOTA_BENCHMARKS = {
    "storage_gib": 5.0,           # Cloud Storage 常见每月免费存储基准 (GiB)
    "run_requests": 2_000_000.0,  # Cloud Run 每月免费请求数基准
    "bq_query_gib": 1024.0,       # BigQuery 每月免费查询数据量基准 (1 TB = 1024 GiB)
}
# =====================================================

gcs_client = storage.Client(project=PROJECT_ID)
bq_client = bigquery.Client(project=PROJECT_ID)


def send_tg(text: str, chat_id: str = None):
    if not TG_TOKEN:
        print("未配置 TG_TOKEN，跳过推送")
        return
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    resp = requests.post(
        url,
        json={"chat_id": chat_id or TG_USER, "text": text, "parse_mode": "HTML"},
        timeout=15,
    )
    resp.raise_for_status()


def load_state(month_str: str) -> dict:
    bucket = gcs_client.bucket(STATE_BUCKET)
    blob = bucket.blob(STATE_BLOB)
    default_state = {
        "month": month_str,
        "alert_step": 0,
        "last_daily_slot": "",
    }
    if not blob.exists():
        return default_state
    try:
        data = json.loads(blob.download_as_text(encoding="utf-8"))
        if data.get("month") != month_str:
            return default_state
        default_state.update(data)
        return default_state
    except Exception:
        return default_state


def save_state(state: dict):
    bucket = gcs_client.bucket(STATE_BUCKET)
    blob = bucket.blob(STATE_BLOB)
    blob.upload_from_string(
        json.dumps(state, ensure_ascii=False),
        content_type="application/json",
    )


def format_bytes(b: float) -> str:
    for unit in ["B", "KiB", "MiB", "GiB", "TiB"]:
        if b < 1024.0:
            return f"{b:.2f} {unit}"
        b /= 1024.0
    return f"{b:.2f} PiB"


def to_gib(amount: float, unit: str) -> float:
    u = (unit or "").lower()
    if u in ("byte", "bytes"):
        return amount / (1024 ** 3)
    if u in ("kibibyte", "kib", "kilobyte", "kb"):
        return amount / (1024 ** 2)
    if u in ("mebibyte", "mib", "megabyte", "mb"):
        return amount / 1024.0
    if u in ("gibibyte", "gib", "gigabyte", "gb"):
        return amount
    if u in ("tebibyte", "tib", "terabyte", "tb"):
        return amount * 1024.0
    if u == "byte-seconds":
        return amount / (1024 ** 3 * 86400 * 30)
    return 0.0


def fmt_qty(amount: float, unit: str) -> str:
    u = (unit or "").lower()
    if u in ("byte", "bytes"):
        gib = amount / (1024 ** 3)
        return f"{gib:.2f} GB" if gib >= 1.0 else f"{amount / (1024 ** 2):.1f} MB"
    if u in ("gibibyte", "gib", "gigabyte", "gb"):
        return f"{amount:.2f} GB"
    if u in ("seconds", "second", "s"):
        return f"{amount / 3600:.2f} 小时"
    if u == "byte-seconds":
        return f"{amount / (1024 ** 3 * 86400):.2f} GB·天"
    if u in ("requests", "count"):
        return f"{int(amount):,} 次"
    return f"{amount:.2f} {unit}".strip()


# ----------------- 1. 网卡级实时监控 -----------------
def fetch_series(token: str, metric_type: str, start_iso: str, end_iso: str, align_sec: int = 86400):
    url = f"https://monitoring.googleapis.com/v3/projects/{PROJECT_ID}/timeSeries"
    params = {
        "filter": f'metric.type="{metric_type}"',
        "interval.startTime": start_iso,
        "interval.endTime": end_iso,
        "aggregation.alignmentPeriod": f"{align_sec}s",
        "aggregation.perSeriesAligner": "ALIGN_SUM",
        "pageSize": "1000",
    }
    results = []
    page_token = None
    while True:
        if page_token:
            params["pageToken"] = page_token
        resp = requests.get(url, headers={"Authorization": f"Bearer {token}"}, params=params, timeout=20)
        resp.raise_for_status()
        data = resp.json()
        results.extend(data.get("timeSeries", []))
        page_token = data.get("nextPageToken")
        if not page_token:
            break
    return results


def sum_points(ts) -> float:
    total = 0.0
    for p in ts.get("points", []):
        val = p.get("value", {})
        if "int64Value" in val:
            total += int(val["int64Value"])
        elif "doubleValue" in val:
            total += float(val["doubleValue"])
    return total


def query_nic_traffic():
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    creds.refresh(GoogleAuthRequest())
    token = creds.token

    now = datetime.now(timezone.utc)
    month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    start_iso = month_start.strftime("%Y-%m-%dT%H:%M:%SZ")
    end_iso = now.strftime("%Y-%m-%dT%H:%M:%SZ")

    vm_stats = defaultdict(lambda: {"out": 0.0, "in": 0.0})
    for direction, m_type in [
        ("out", "compute.googleapis.com/instance/network/sent_bytes_count"),
        ("in", "compute.googleapis.com/instance/network/received_bytes_count"),
    ]:
        for ts in fetch_series(token, m_type, start_iso, end_iso, 86400):
            name = ts.get("metric", {}).get("labels", {}).get("instance_name", "unknown-vm")
            zone = ts.get("resource", {}).get("labels", {}).get("zone", "unknown")
            vm_stats[(name, zone)][direction] += sum_points(ts)

    run_stats = defaultdict(lambda: {"out": 0.0, "in": 0.0})
    for direction, m_type in [
        ("out", "run.googleapis.com/container/network/sent_bytes_count"),
        ("in", "run.googleapis.com/container/network/received_bytes_count"),
    ]:
        for ts in fetch_series(token, m_type, start_iso, end_iso, 86400):
            svc = ts.get("resource", {}).get("labels", {}).get("service_name", "unknown-run")
            loc = ts.get("resource", {}).get("labels", {}).get("location", "unknown")
            run_stats[(svc, loc)][direction] += sum_points(ts)

    end_5m = now - timedelta(minutes=1)
    start_5m = end_5m - timedelta(minutes=5)
    bytes_5m = 0.0
    for m_type in [
        "compute.googleapis.com/instance/network/sent_bytes_count",
        "run.googleapis.com/container/network/sent_bytes_count",
    ]:
        for ts in fetch_series(
            token,
            m_type,
            start_5m.strftime("%Y-%m-%dT%H:%M:%SZ"),
            end_5m.strftime("%Y-%m-%dT%H:%M:%SZ"),
            300,
        ):
            bytes_5m += sum_points(ts)
    bw_mbps = (bytes_5m * 8.0) / (300.0 * 1_000_000.0)

    total_out = sum(d["out"] for d in vm_stats.values()) + sum(d["out"] for d in run_stats.values())
    total_in = sum(d["in"] for d in vm_stats.values()) + sum(d["in"] for d in run_stats.values())

    return {
        "vm_stats": vm_stats,
        "run_stats": run_stats,
        "total_out": total_out,
        "total_in": total_in,
        "total_all": total_out + total_in,
        "total_out_gib": total_out / (1024 ** 3),
        "bw_mbps": bw_mbps,
    }


# ----------------- 2. BigQuery 账单与各服务用量/免费额度比例 -----------------
def _run_bq_month_query(target_month: str) -> list:
    sql = f"""
    SELECT
      service.description AS service_name,
      sku.description AS sku_desc,
      usage.unit AS unit,
      SUM(usage.amount) AS usage_amount,
      SUM(cost) AS gross_cost,
      SUM(IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)) AS credit_amount,
      SUM(cost) + SUM(IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)) AS net_cost
    FROM `{BQ_TABLE}`
    WHERE invoice.month = @invoice_month
      AND project.id = @project_id
    GROUP BY service_name, sku_desc, unit
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("invoice_month", "STRING", target_month),
            bigquery.ScalarQueryParameter("project_id", "STRING", PROJECT_ID),
        ]
    )
    return list(bq_client.query(sql, job_config=job_config).result())


def query_billing_summary(invoice_month: str) -> dict:
    if not BQ_TABLE:
        return {"ok": False, "row_count": 0, "error": "BQ_TABLE 未配置"}
    try:
        actual_month = invoice_month
        rows = _run_bq_month_query(invoice_month)

        # 若当月尚无数据，自动回退查询当前项目中最近有数据的账期
        if not rows:
            latest_sql = f"""
            SELECT MAX(invoice.month) AS latest_month
            FROM `{BQ_TABLE}`
            WHERE project.id = @project_id
            """
            latest_cfg = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("project_id", "STRING", PROJECT_ID),
                ]
            )
            latest_res = list(bq_client.query(latest_sql, job_config=latest_cfg).result())
            latest_month = latest_res[0].latest_month if latest_res else None
            if latest_month and latest_month != invoice_month:
                actual_month = latest_month
                rows = _run_bq_month_query(latest_month)
    except Exception as e:
        print(f"BigQuery 账单查询失败: {e}")
        return {"ok": False, "row_count": 0, "error": str(e)[:120]}

    total_gross = 0.0
    total_credit = 0.0
    total_net = 0.0
    free_pool_gib = 0.0
    paid_traffic_gib = 0.0
    paid_traffic_cost = 0.0

    services = defaultdict(lambda: {
        "gross": 0.0,
        "credit": 0.0,
        "net": 0.0,
        "gib": 0.0,
        "requests": 0.0,
        "items": [],
    })

    for r in rows:
        svc = r.service_name or "其他服务"
        sku = r.sku_desc or "未命名项目"
        sku_l = sku.lower()
        unit_raw = r.unit or ""
        unit_l = unit_raw.lower()
        amt = float(r.usage_amount or 0.0)
        gross = float(r.gross_cost or 0.0)
        credit = float(r.credit_amount or 0.0)
        net = float(r.net_cost or 0.0)

        total_gross += gross
        total_credit += credit
        total_net += net

        gib_val = to_gib(amt, unit_l)
        services[svc]["gross"] += gross
        services[svc]["credit"] += credit
        services[svc]["net"] += net
        services[svc]["gib"] += gib_val
        if unit_l in ("requests", "count"):
            services[svc]["requests"] += amt
        services[svc]["items"].append((sku, amt, unit_raw, gross, credit, net))

        if gib_val > 0 and any(k in sku_l for k in ["egress", "traffic", "network", "bandwidth"]):
            if "standard tier" in sku_l and not any(k in sku_l for k in ["cdn", "peering", "interconnect", "china"]):
                free_pool_gib += gib_val
            elif net > 0.0001 or any(k in sku_l for k in ["cdn", "premium tier", "interconnect", "peering"]):
                paid_traffic_gib += gib_val
                paid_traffic_cost += max(net, 0.0)

    over_200_gib = max(0.0, free_pool_gib - FREE_TRAFFIC_GIB)
    in_200_gib = min(free_pool_gib, FREE_TRAFFIC_GIB)
    outside_200_gib = paid_traffic_gib + over_200_gib

    return {
        "ok": True,
        "row_count": len(rows),
        "requested_month": invoice_month,
        "actual_month": actual_month,
        "total_gross": total_gross,
        "total_credit": total_credit,
        "total_net": total_net,
        "in_200_gib": in_200_gib,
        "outside_200_gib": outside_200_gib,
        "paid_traffic_cost": paid_traffic_cost,
        "services": services,
    }


def format_service_quota_line(svc_name: str, info: dict) -> str:
    name_l = svc_name.lower()
    net = info["net"]
    gross = info["gross"]
    credit = info["credit"]

    top_sku, top_amt, top_unit, _, _, _ = sorted(
        info["items"], key=lambda x: (abs(x[5]), abs(x[3]), abs(x[1])), reverse=True
    )[0]
    qty_text = fmt_qty(top_amt, top_unit)

    quota_note = ""
    if "storage" in name_l and info["gib"] > 0:
        pct = (info["gib"] / FREE_QUOTA_BENCHMARKS["storage_gib"]) * 100.0
        quota_note = f"，约为 {FREE_QUOTA_BENCHMARKS['storage_gib']:.0f}GB 免费参考额度的 <b>{pct:.1f}%</b>"
    elif "cloud run" in name_l and info["requests"] > 0:
        pct = (info["requests"] / FREE_QUOTA_BENCHMARKS["run_requests"]) * 100.0
        quota_note = f"，约为 200万次免费请求额度的 <b>{pct:.2f}%</b>"
    elif "bigquery" in name_l and info["gib"] > 0:
        pct = (info["gib"] / FREE_QUOTA_BENCHMARKS["bq_query_gib"]) * 100.0
        quota_note = f"，约为 1TB 免费查询额度的 <b>{pct:.2f}%</b>"
    elif abs(credit) > 0.0001 and abs(gross) > 0.0001:
        covered_pct = min(100.0, (abs(credit) / abs(gross)) * 100.0)
        quota_note = f"，赠金/免费额度已抵扣 <b>{covered_pct:.0f}%</b>"

    return (
        f"• <b>{svc_name}</b>: 用量 <code>{qty_text}</code>（{top_sku[:24]}）{quota_note} → "
        f"实付 <b>${net:.2f}</b>（原价 ${gross:.2f}）"
    )


def build_message(month_str: str, nic: dict, bq: dict, header: str, reason: str = "") -> str:
    now_cn = datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M")
    pct_nic = (nic["total_out_gib"] / QUOTA_GIB) * 100

    lines = [
        header,
        f"项目: <code>{PROJECT_ID}</code> | 月份: <code>{month_str}</code>",
        f"时间: {now_cn} (UTC+8)",
    ]
    if reason:
        lines.append(f"触发: <b>{reason}</b>")

    # 1. 网卡级实时流量
    lines += [
        "",
        "📈 <b>网卡级流量（含内网与免费入站，近实时）</b>",
        f"• 总出站: <b>{format_bytes(nic['total_out'])}</b> ({pct_nic:.1f}% / 200 GiB)",
        f"• 总入站: <code>{format_bytes(nic['total_in'])}</code> | 双向: <code>{format_bytes(nic['total_all'])}</code>",
        f"• 近 5 分钟均速: <b>{nic['bw_mbps']:.2f} Mbps</b>",
    ]
    for (name, zone), d in sorted(nic["vm_stats"].items(), key=lambda x: x[1]["out"], reverse=True)[:5]:
        lines.append(f"  └ VM <code>{name}</code> ({zone}): 出 {format_bytes(d['out'])} / 入 {format_bytes(d['in'])}")
    for (svc, loc), d in sorted(nic["run_stats"].items(), key=lambda x: x[1]["out"], reverse=True)[:3]:
        lines.append(f"  └ Run <code>{svc}</code> ({loc}): 出 {format_bytes(d['out'])} / 入 {format_bytes(d['in'])}")

    # 2. BigQuery 账单费用与各服务用量/免费额度比例
    lines.append("")
    if bq.get("ok") and bq.get("row_count", 0) > 0:
        pct_200 = (bq["in_200_gib"] / FREE_TRAFFIC_GIB) * 100
        m_label = (
            f"BigQuery 账期 {bq['actual_month']}"
            if bq.get("actual_month") == bq.get("requested_month")
            else f"{bq['requested_month']} 暂未出账，展示最近账期 {bq['actual_month']}"
        )
        lines += [
            f"💵 <b>账单费用与各服务用量（{m_label}）</b>",
            f"• 原价: <code>${bq['total_gross']:.2f}</code> | 抵扣: <code>${bq['total_credit']:.2f}</code> | <b>实付: <code>${bq['total_net']:.2f}</code></b>",
            f"• 流量 200G 免费池内: <b>{bq['in_200_gib']:.2f} GB</b> ({pct_200:.1f}%) | 200G 外/计费: <b>{bq['outside_200_gib']:.2f} GB</b> (${bq['paid_traffic_cost']:.2f})",
            "",
            "📦 <b>各服务用量与免费额度使用情况</b>",
        ]
        sorted_svcs = sorted(
            bq["services"].items(),
            key=lambda x: (abs(x[1]["net"]), abs(x[1]["gross"]), x[1]["gib"]),
            reverse=True,
        )
        for svc_name, info in sorted_svcs[:10]:
            lines.append(format_service_quota_line(svc_name, info))
    else:
        err_tip = f" ({bq.get('error')})" if bq.get("error") else ""
        lines.append(f"💵 <b>账单与各服务用量</b>: 暂无账单行记录或尚未写入{err_tip}")

    return "\n".join(lines)


@functions_framework.http
def check_traffic(request):
    now_utc = datetime.now(timezone.utc)
    now_cn = now_utc.astimezone(timezone(timedelta(hours=8)))
    month_str = now_utc.strftime("%Y-%m")
    invoice_month = now_utc.strftime("%Y%m")

    # 1. Telegram Webhook 指定关键词自主查询
    body = request.get_json(silent=True) or {}
    if "message" in body:
        webhook_secret = os.environ.get("TG_WEBHOOK_SECRET", "")
        if webhook_secret and request.headers.get("X-Telegram-Bot-Api-Secret-Token") != webhook_secret:
            return "Forbidden", 403

        chat_id = str(body["message"].get("chat", {}).get("id", ""))
        text = (body["message"].get("text") or "").strip()
        if chat_id != TG_USER or text not in ("/traffic", "流量", "查流量", "账单", "查账单"):
            return "Ignored", 200

        nic = query_nic_traffic()
        bq = query_billing_summary(invoice_month)
        msg = build_message(month_str, nic, bq, "📊 <b>GCP 流量、费用与服务用量报告 (自主查询)</b>")
        send_tg(msg, chat_id=chat_id)
        return "OK", 200

    # 2. 每小时定时巡检或手动 ?force=1
    force = request.args.get("force") == "1"

    nic = query_nic_traffic()
    state = load_state(month_str)

    # 判断是否达到新的 20% 流量阶梯 (20%, 40%, 60%...)
    pct_nic = (nic["total_out_gib"] / QUOTA_GIB) * 100.0
    cur_step = int(pct_nic // STEP_PCT)
    is_traffic_step = cur_step > state.get("alert_step", 0)

    # 判断是否到达每日 12:00 / 22:00 (UTC+8) 必推时段
    daily_slot = now_cn.strftime("%Y-%m-%d-%H")
    is_daily_due = (now_cn.hour in DAILY_REPORT_HOURS) and (state.get("last_daily_slot") != daily_slot)

    reasons = []
    if is_traffic_step:
        reasons.append(f"网卡出站达到 {cur_step * int(STEP_PCT)}% 阶梯 ({nic['total_out_gib']:.2f} GiB)")
    if is_daily_due:
        reasons.append(f"每日定时简报 ({now_cn.hour:02d}:00)")

    # 未达 20% 阶梯且非定时/强制推送 -> 直接跳过（不查 BigQuery、不发通知）
    if not force and not reasons:
        return f"OK. Out: {nic['total_out_gib']:.2f} GiB ({pct_nic:.1f}%), BW: {nic['bw_mbps']:.2f} Mbps", 200

    if not reasons and force:
        reasons.append("手动强制推送")

    # 只有确认要推送时，才查询 BigQuery 账单与各服务用量
    bq = query_billing_summary(invoice_month)
    header = "⚠️ <b>GCP 流量阶梯提醒</b>" if is_traffic_step else "📊 <b>GCP 流量、费用与服务用量报告</b>"
    msg = build_message(month_str, nic, bq, header, " / ".join(reasons))
    send_tg(msg)

    # 更新状态防止重复提醒
    changed = False
    if is_traffic_step:
        state["alert_step"] = cur_step
        changed = True
    if is_daily_due:
        state["last_daily_slot"] = daily_slot
        changed = True
    if changed:
        save_state(state)

    return "Alert sent", 200
