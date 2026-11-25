# TLCN: Xay dung Kho Du lieu Phan tich Thi truong Chung khoan Viet Nam

## Cau truc project
cat > README.md <<'EOF'
# TLCN: Xay dung Kho Du lieu Phan tich Thi truong Chung khoan Viet Nam

## Cau truc project
TLCN_DWH/
├── airflow_project/ # Airflow DAGs, Docker Compose, ETL pipeline
│ ├── dags/ # DAG files + anomaly_lib.py
│ ├── scripts/ # run_dbt_and_alert.sh
│ ├── sql/ # Schema SQL
│ ├── Dockerfile
│ ├── docker-compose.yaml
│ └── .github/workflows/ # CI: Docker build + DAG validation
└── stock_dwh/ # dbt project (star schema, transforms, tests)
├── models/
│ ├── staging/ # 11 staging models + sources
│ └── marts/ # 9 dims + 8 facts + 1 report
├── seeds/ # dim_source, dim_model, dim_index, dim_corporate_action_type
├── macros/ # bigint_key, int_key, safe_numeric
├── tests/ # Custom data tests
└── .github/workflows/ # CI: dbt test


## Cong nghe

- **Orchestration**: Apache Airflow 2.10.3
- **Data Warehouse**: PostgreSQL 16
- **Data Modeling**: dbt 1.12.5
- **Containerization**: Docker Compose
- **CI/CD**: GitHub Actions
- **Nguon du lieu**: KBS Securities (chinh), SSI iBoard (failover)
- **Anomaly Detection**: Modified Z-score, Isolation Forest (scikit-learn)
- **Forecasting**: NAIVE, ARIMA, LSTM (PyTorch)

## Cach chay

```bash
cd airflow_project
docker compose up -d
cd ../stock_dwh
dbt build
```
