# Credit Risk Analytics

An end-to-end credit risk analytics project integrating Python-based ETL, Amazon S3, SQL, machine learning, and Power BI to analyze borrower profiles, segment credit risk, and evaluate loan default patterns.

## Technology Stack

| Layer | Technologies |
| --- | --- |
| Data ingestion and transformation | Python, Pandas, NumPy |
| Cloud storage | Amazon S3, Boto3, CSV, Apache Parquet |
| Database and analytics | SQLite, SQL (MySQL-style queries) |
| Machine learning | Scikit-learn, XGBoost |
| Data visualization | Power BI, Matplotlib, Seaborn |
| Development | Jupyter Notebook, Git, GitHub |

## Architecture

```mermaid
flowchart TD
    A[Loan Customer Data] --> B[Python ETL]
    B --> C[Validation and Transformation]
    C --> D[Processed CSV]
    S[Amazon S3 Raw CSV] --> E[Python ETL - S3]
    E --> F[S3 CSV / Parquet Output]
    A --> G[Exploratory Data Analysis]
    G --> H[Cleaned Dataset]
    H --> I[SQLite / SQL Analytics]
    A --> J[ML Preprocessing and Classification]
    K[Power BI] --> L[Credit Risk Dashboard]
```

The project contains local and S3-targeted ETL workflows, SQL analysis, independent model-training notebooks, and a Power BI report. A historical S3 CSV execution is recorded in the pipeline logs.

## Key Features

- **Data engineering:** CSV ingestion, required-column validation, schema enforcement, conditional median imputation, and execution logging.
- **Cloud processing:** S3-based input and output scripts supporting CSV and Parquet.
- **Risk segmentation:** Credit-score bands, income groups, borrower risk flags, and income-to-loan ratios.
- **SQL analytics:** Default rates, borrower risk ranking, employment segmentation, geographic distribution, and dimensional-modeling examples.
- **Predictive analytics:** Default classification using XGBoost, Random Forest, and Logistic Regression.
- **Business intelligence:** Power BI dashboards for visual credit risk analysis.

## Dataset

The included sample contains **200 borrower records** with nine source attributes covering customer ID, age, income, loan amount, tenure, employment type, credit score, city, and default status.

| Engineered feature | Definition |
| --- | --- |
| `is_high_risk` | Credit score below 600 |
| `income_to_loan_ratio` | Income divided by loan amount |
| `credit_score_group` | Credit-score segmentation |
| `income_group` | Income-based segmentation |
| `risk_flag` | High-risk or low-risk classification |

## Analytics Results

| Metric | Value |
| --- | ---: |
| Total borrowers | 200 |
| Recorded defaults | 50 |
| Non-defaults | 150 |
| Overall default rate | 25% |

### Default Rate by Employment Type

| Employment type | Borrowers | Defaults | Default rate |
| --- | ---: | ---: | ---: |
| Contract | 60 | 50 | 83.33% |
| Salaried | 75 | 0 | 0% |
| Business | 65 | 0 | 0% |

### Default Rate by Credit Score

| Credit score | Borrowers | Default rate |
| --- | ---: | ---: |
| Below 600 | 26 | 100% |
| 600–700 | 48 | 50% |
| Above 700 | 126 | 0% |

These results describe the included sample using the SQL notebook's score-band definitions.

## Machine Learning

The modeling workflow uses numeric feature scaling, categorical one-hot encoding, and an 80/20 train-test split.

| Model | Test accuracy |
| --- | ---: |
| XGBoost | 100% |
| Random Forest | 100% |
| Logistic Regression | 97.5% |

Evaluation includes classification reports, feature importance, and a confusion matrix. Results are from the saved notebook's 40-record test set and are not independently validated production metrics.

## Power BI Dashboard

![Credit Risk Dashboard 1](powerbi/Screenshot01.png)

![Credit Risk Dashboard 2](powerbi/Screenshot02.png)

![Credit Risk Dashboard 3](powerbi/Screenshot03.png)

![Credit Risk Dashboard 4](powerbi/Screenshot04.png)

[Power BI report (.pbix)](powerbi/credit_risk_dashboard.pbix)

## Repository Structure

```text
credit-risk_analytics/
├── data/                  # Raw, cleaned and processed datasets
├── logs/                  # ETL execution logs
├── notebooks/
│   ├── credit_risk_eda.ipynb
│   └── modeling_credit_risk.ipynb
├── powerbi/               # Power BI report and dashboard previews
├── sql/
│   ├── Database/          # SQLite database
│   ├── credit_risk_analysis.sql
│   ├── credit_risk_data_modeling.sql
│   └── sql_analysis.ipynb
├── src/
│   ├── credit_script.py   # Local CSV ETL
│   ├── pipeline.py        # S3 CSV ETL
│   └── pipeline-parquet.py # S3 Parquet ETL
└── README.md
```

## Getting Started

```bash
git clone https://github.com/sangammis/credit-risk_analytics.git
cd credit-risk_analytics

python3 -m venv venv
source venv/bin/activate
pip install pandas numpy matplotlib seaborn scikit-learn xgboost jupyter

python src/credit_script.py
jupyter notebook
```

Run the ETL from the repository root. Open the EDA, SQL, and modeling notebooks from their respective directories. The local ETL writes its output to `data/processed_loan_customers.csv`.

For S3 execution, install `boto3`, `s3fs`, and `pyarrow`, configure AWS credentials and permissions, and set the bucket and object paths in the relevant script. Open the PBIX report in Power BI Desktop and reconnect the data source if required.
