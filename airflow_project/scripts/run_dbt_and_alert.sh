#!/bin/bash
# run_dbt_and_alert.sh — Chạy dbt build và gửi kết quả qua Telegram
# Dùng sau khi DAG extract dữ liệu mới xong, trước khi trigger DAG anomaly_detection
set -euo pipefail

# Load Telegram credentials
if [ -f ~/.telegram_env ]; then
    source ~/.telegram_env
fi

DBT_DIR="${DBT_DIR:-$HOME/stock_dwh}"
cd "$DBT_DIR"

echo "[$(date '+%Y-%m-%d %H:%M:%S')] Bắt đầu dbt build..."

# Chạy dbt build, lưu output
OUTPUT=$(dbt build 2>&1) || true
EXIT_CODE=${PIPESTATUS[0]:-$?}

# Đếm kết quả
PASS=$(echo "$OUTPUT" | grep -oP 'PASS=\K\d+' || echo 0)
WARN=$(echo "$OUTPUT" | grep -oP 'WARN=\K\d+' || echo 0)
ERROR=$(echo "$OUTPUT" | grep -oP 'ERROR=\K\d+' || echo 0)
TOTAL=$(echo "$OUTPUT" | grep -oP 'TOTAL=\K\d+' || echo 0)

echo "[$(date '+%Y-%m-%d %H:%M:%S')] Kết thúc: PASS=$PASS WARN=$WARN ERROR=$ERROR TOTAL=$TOTAL"

# Gửi Telegram
if [ -n "${TELEGRAM_BOT_TOKEN:-}" ] && [ -n "${TELEGRAM_CHAT_ID:-}" ]; then
    if [ "$ERROR" -gt 0 ]; then
        ICON="❌"
        # Trích dòng lỗi
        ERRORS=$(echo "$OUTPUT" | grep -A1 '\[ERROR\]' | head -10)
        MSG="$ICON dbt build THẤT BẠI
PASS=$PASS | WARN=$WARN | ERROR=$ERROR | TOTAL=$TOTAL

Lỗi:
$ERRORS"
    else
        ICON="✅"
        MSG="$ICON dbt build THÀNH CÔNG
PASS=$PASS | WARN=$WARN | ERROR=$ERROR | TOTAL=$TOTAL"
    fi

    curl -s -X POST "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage" \
        -d chat_id="${TELEGRAM_CHAT_ID}" \
        -d text="${MSG}" \
        -d parse_mode="HTML" > /dev/null 2>&1 || echo "⚠️ Gửi Telegram thất bại"
fi

# Exit với mã lỗi nếu có
if [ "$ERROR" -gt 0 ]; then
    exit 1
fi
