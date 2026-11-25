#!/usr/bin/env bash
# Chạy dbt build rồi báo kết quả qua Telegram. Đặt tại ~/stock_dwh/
set -u
cd "$(dirname "$0")"
source ~/.telegram_env

LOG=$(mktemp)
dbt build > "$LOG" 2>&1
STATUS=$?
SUMMARY=$(sed 's/\x1b\[[0-9;]*m//g' "$LOG" | grep -E "Done\. PASS=" | tail -1)
FAILED=$(sed 's/\x1b\[[0-9;]*m//g' "$LOG" | grep -E " (ERROR|FAIL) " | head -10)

if [ "$STATUS" -eq 0 ]; then
  TEXT="[OK] dbt build thành công
${SUMMARY}"
else
  TEXT="[LỖI] dbt build thất bại
${SUMMARY}
${FAILED}"
fi

curl -s -o /dev/null -X POST "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage" \
  --data-urlencode "chat_id=${TELEGRAM_CHAT_ID}" \
  --data-urlencode "text=${TEXT}"

cat "$LOG"
rm -f "$LOG"
exit "$STATUS"
