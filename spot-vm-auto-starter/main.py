import os
import time
import json
import base64
import requests
from flask import Flask
import google.auth
from googleapiclient.discovery import build

app = Flask(__name__)

TG_TOKEN = os.environ.get("TG_TOKEN", "")
TG_USER = str(os.environ.get("TG_USER", "434841373"))

def send_tg(text: str):
    if not TG_TOKEN:
        return
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    try:
        # 使用 json= 参数，requests 自动按 UTF-8 编码发送，彻底杜绝 ascii codec 报错
        resp = requests.post(
            url,
            json={"chat_id": TG_USER, "text": text, "parse_mode": "HTML"},
            timeout=10
        )
        resp.raise_for_status()
    except Exception as e:
        print(f"Telegram 通知发送失败: {e}")

@app.route("/", methods=["POST"])
def handle_pubsub(request):
    envelope = request.get_json(silent=True)
    if not envelope or "message" not in envelope:
        return "Bad Request: invalid Pub/Sub message", 400

    try:
        raw_data = envelope["message"].get("data", "")
        payload = json.loads(base64.b64decode(raw_data).decode("utf-8"))
        project = payload["project"]
        zone = payload["zone"]
        instance = payload["instance"]
    except Exception as e:
        print(f"解析消息失败: {e}")
        return "Invalid payload", 400

    send_tg(f"⚠️ <b>收到 Spot 实例关机信号</b>\n实例: <code>{instance}</code>\n可用区: <code>{zone}</code>\n动作: 等待彻底停机后自动拉起...")

    credentials, _ = google.auth.default()
    compute = build("compute", "v1", credentials=credentials, cache_discovery=False)
    time.sleep(120)
    # 1. 轮询等待实例从 STOPPING 彻底变为 TERMINATED（最长等待 90 秒）
    for _ in range(18):
        inst_info = compute.instances().get(project=project, zone=zone, instance=instance).execute()
        status = inst_info.get("status")
        if status == "TERMINATED":
            break
        if status == "RUNNING":
            print(f"实例 {instance} 已处于 RUNNING 状态，无需操作")
            return "Already running", 200
        time.sleep(5)
    else:
        err_msg = f"❌ <b>等待实例停机超时</b>\n实例: <code>{instance}</code> 当前仍未进入 TERMINATED 状态"
        send_tg(err_msg)
        return "Timeout waiting for TERMINATED", 500

    # 2. 执行开机操作（含简单重试应对临时算力池波动）
    for attempt in range(1, 4):
        try:
            compute.instances().start(project=project, zone=zone, instance=instance).execute()
            send_tg(f"✅ <b>Spot 实例自动开机指令已发送</b>\n实例: <code>{instance}</code>\n可用区: <code>{zone}</code>\n尝试次数: 第 {attempt} 次")
            return "Started", 200
        except Exception as e:
            print(f"[第 {attempt} 次尝试] 开机异常: {e}")
            if attempt == 3:
                send_tg(f"❌ <b>Spot 实例自动开机失败</b>\n实例: <code>{instance}</code>\n原因: <code>{str(e)[:200]}</code>")
                return "Start failed", 500
            time.sleep(10)

    return "OK", 200

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8080)))
