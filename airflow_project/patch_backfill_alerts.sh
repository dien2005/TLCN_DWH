#!/usr/bin/env bash
# Gắn on_failure_callback cho 6 DAG backfill. Chạy 1 lần, an toàn nếu chạy lại.
cd ~/airflow_project/dags || exit 1
for f in backfill_*_dag.py; do
  if grep -q "alert_on_failure" "$f"; then echo "bỏ qua (đã có): $f"; continue; fi
  sed -i '0,/^from kbs_common import/s//from kbs_common import alert_on_failure\nfrom kbs_common import/' "$f"
  sed -i 's/default_args={"owner": "duonghao",/default_args={"owner": "duonghao", "on_failure_callback": alert_on_failure,/' "$f"
  echo "đã sửa: $f"
done
grep -c "alert_on_failure" backfill_*_dag.py
