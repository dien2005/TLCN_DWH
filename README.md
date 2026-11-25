<h1 align="center">📈 TLCN: Xây dựng Kho Dữ liệu Phân tích Thị trường Chứng khoán Việt Nam</h1>

<p align="center">
  <img src="https://img.shields.io/badge/Airflow-2.10.3-017CEE?logo=apacheairflow&logoColor=white" alt="Airflow">
  <img src="https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL">
  <img src="https://img.shields.io/badge/dbt-1.12.5-FF694B?logo=dbt&logoColor=white" alt="dbt">
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white" alt="Docker">
  <img src="https://img.shields.io/badge/CI%2FCD-GitHub_Actions-2088FF?logo=githubactions&logoColor=white" alt="GitHub Actions">
</p>

Đồ án xây dựng kho dữ liệu (Data Warehouse) cho thị trường chứng khoán Việt Nam, gồm pipeline ETL tự động, mô hình hóa dữ liệu dạng star schema, phát hiện bất thường và dự báo giá.

## 📑 Mục lục

- [Kiến trúc tổng quan](#-kiến-trúc-tổng-quan)
- [Công nghệ sử dụng](#-công-nghệ-sử-dụng)
- [Cấu trúc project](#-cấu-trúc-project)
- [Hướng dẫn chạy](#-hướng-dẫn-chạy)
- [CI/CD](#-cicd)

## 🏗️ Kiến trúc tổng quan

```text
KBS Securities (chính) ─┐
                        ├─▶ Airflow (ETL) ─▶ PostgreSQL ─▶ dbt (staging → marts) ─▶ Báo cáo
SSI iBoard (failover) ──┘                                         │
                                                                  ▼
                                              Anomaly Detection & Forecasting
```

## 🛠️ Công nghệ sử dụng

| Thành phần | Công nghệ |
|---|---|
| Orchestration | Apache Airflow 2.10.3 |
| Data Warehouse | PostgreSQL 16 |
| Data Modeling | dbt 1.12.5 |
| Containerization | Docker Compose |
| CI/CD | GitHub Actions |
| Nguồn dữ liệu | KBS Securities (chính), SSI iBoard (failover) |
| Anomaly Detection | Modified Z-score, Isolation Forest (scikit-learn) |
| Forecasting | NAIVE, ARIMA, LSTM (PyTorch) |

## 📂 Cấu trúc project

```text
TLCN_DWH/
├── airflow_project/              # Airflow DAGs, Docker Compose, ETL pipeline
│   ├── dags/                     # DAG files + anomaly_lib.py
│   ├── scripts/                  # run_dbt_and_alert.sh
│   ├── sql/                      # Schema SQL
│   ├── Dockerfile
│   ├── docker-compose.yaml
│   └── .github/workflows/        # CI: Docker build + DAG validation
└── stock_dwh/                    # dbt project (star schema, transforms, tests)
    ├── models/
    │   ├── staging/              # 11 staging models + sources
    │   └── marts/                # 9 dims + 8 facts + 1 report
    ├── seeds/                    # dim_source, dim_model, dim_index, dim_corporate_action_type
    ├── macros/                   # bigint_key, int_key, safe_numeric
    ├── tests/                    # Custom data tests
    └── .github/workflows/        # CI: dbt test
```

## 🚀 Hướng dẫn chạy

**1. Khởi động Airflow và PostgreSQL**

```bash
cd airflow_project
docker compose up -d
```

**2. Build mô hình dữ liệu với dbt**

```bash
cd ../stock_dwh
dbt build
```

## ✅ CI/CD

| Project | Workflow | Nội dung |
|---|---|---|
| `airflow_project` | GitHub Actions | Build Docker image + validate DAG |
| `stock_dwh` | GitHub Actions | Chạy `dbt test` |
