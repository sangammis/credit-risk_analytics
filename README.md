# Credit Risk Analytics

A portfolio project exploring borrower default risk through **Python ETL, exploratory data analysis (EDA), SQL analysis, machine-learning experiments, and Power BI reporting**. The repository includes a local CSV processing workflow and separate Python scripts configured to read from and write to Amazon S3.

> **Implementation scope:** This repository demonstrates analytical workflows on a 200-record loan-customer sample. It is **not** a deployed end-to-end lakehouse or a production credit decisioning system. In particular, Databricks, Apache Spark, Delta Lake Bronze/Silver/Gold tables, Snowflake, AWS Glue jobs, and Amazon Athena integrations are **not implemented in the committed code**.

## Business questions

- How does observed default frequency differ by employment type, credit-score band, and city?
- How can borrower attributes be cleaned, validated, and transformed for analysis?
- Can classification models distinguish records labeled as defaults in this sample?
- How can SQL and Power BI communicate borrower and portfolio risk patterns?

## What is implemented

| Area | Evidence in repository | Status |
| --- | --- | --- |
| Local CSV ETL | `src/credit_script.py`, `data/processed_loan_customers.csv` | Implemented |
| S3 CSV and Parquet workflows | `src/pipeline.py`, `src/pipeline-parquet.py` | Scripts present; an S3-path CSV run is recorded in `logs/pipeline.log`; current cloud configuration not verified |
| Validation and cleaning | Required-column checks, type casting, median imputation rules, logging | Implemented in Python scripts |
| EDA | `notebooks/credit_risk_eda.ipynb` | Implemented |
| SQL exploration | `sql/sql_analysis.ipynb`, `sql/credit_risk_analysis.sql` | SQLite notebook and separate MySQL-style SQL queries |
| Dimensional-modeling example | `sql/credit_risk_data_modeling.sql` | Example DDL/CTAS; join inconsistency remains (see limitations) |
| Model experimentation | `notebooks/modeling_credit_risk.ipynb` | XGBoost, Random Forest, and Logistic Regression evaluated in notebook |
| BI reporting | `powerbi/credit_risk_dashboard.pbix` and four screenshots | Dashboard file and previews committed |
| Databricks / Spark / Delta Lake / Snowflake | No associated implementation files | Not evidenced in repository |
| AWS Glue / Athena | No job definitions or Athena query assets | Not evidenced in repository |
| Scheduled orchestration / model API / CI tests | No corresponding implementation files | Not evidenced in repository |

## Dataset

The checked-in source dataset, `data/loan_customers.csv`, has **200 rows and 9 columns**:

- `customer_id`, `age`, `income`, `loan_amount`
- `tenure`, `employment_type`, `credit_score`, `city`
- `default_flag` (binary label used for sample analysis and classification)

The repository also contains two **different** derived datasets:

- `data/loan_customers_cleaned.csv`: created by the EDA notebook; adds `credit_score_group`, `income_group`, and `risk_flag`.
- `data/processed_loan_customers.csv`: created by the Python ETL; adds `is_high_risk` and `income_to_loan_ratio`.

The dataset's external source and representativeness are not documented here. Findings should therefore be interpreted as **sample-specific**, not as validated behavior of real lending populations.

## Processing workflow

```text
data/loan_customers.csv
    |
    +--> notebooks/credit_risk_eda.ipynb
    |       --> data/loan_customers_cleaned.csv
    |       --> sql/sql_analysis.ipynb --> SQLite analysis
    |
    +--> src/credit_script.py
            --> required-column checks
            --> schema casting
            --> conditional median filling (credit_score, income, loan_amount)
            --> is_high_risk and income_to_loan_ratio
            --> data/processed_loan_customers.csv

Separate S3-configured scripts:
s3://<bucket>/raw/loan_customers.csv
    +--> src/pipeline.py         --> S3 CSV output
    +--> src/pipeline-parquet.py --> S3 Parquet output
```

The three processing scripts use substantially similar transformation logic. They are **standalone entry points**, not an automated multi-stage medallion pipeline.

### Validation and engineered features

The ETL checks for `credit_score`, `income`, and `loan_amount`, casts selected fields to numeric types, and fills nulls in these three fields with their median when the missing percentage is greater than 0% and at most 20%. It raises an error if the missing percentage exceeds 20%.

The ETL creates:

| Feature | Definition |
| --- | --- |
| `is_high_risk` | `1` when `credit_score < 600`; otherwise `0` |
| `income_to_loan_ratio` | `round(income / loan_amount, 2)` |

The SQL analysis separately computes `loan_amount / income` as `debt_ratio`. **Neither this SQL expression nor `income_to_loan_ratio` is a complete standard debt-to-income measure**, which would normally require debt-payment and income-period information. The repository does **not** implement a credit-utilization ratio because a revolving credit limit/balance is not present in the dataset.

The EDA notebook also constructs exploratory score and income bands. **Band thresholds differ across EDA and SQL scripts**; they should not be treated as one standardized risk policy.

## Exploratory analysis and SQL

The EDA notebook includes descriptive statistics, missing-value checks, employment-type default breakdowns, credit-score distributions, income comparisons, and a correlation heatmap.

SQL assets include:

- `sql/sql_analysis.ipynb`: loads the EDA-derived CSV into SQLite table `loan_customers_table` and runs exploratory queries.
- `sql/credit_risk_analysis.sql`: MySQL-style examples for ranking, income/loan ratios, default rates, score bands, and dimension/fact joins.
- `sql/credit_risk_data_modeling.sql`: illustrative `customer_dim`, `employment_dim`, `credit_dim`, and `loan_fact` creation statements.

**Known SQL issue:** The final query in `credit_risk_analysis.sql` joins `loan_fact` to `employment_dim` using `f.employment_type`, but `loan_fact` as defined in `credit_risk_data_modeling.sql` does not contain that column. That query requires a schema or join correction before execution. Another SQLite notebook query groups by city while using a non-aggregated `credit_score` in `HAVING`; its result should not be interpreted as the count of high-score customers per city.

## Machine-learning experiments

`notebooks/modeling_credit_risk.ipynb` trains and compares:

1. XGBoost classifier
2. Random Forest classifier
3. Logistic Regression

The notebook uses an **80/20 random train/test split** (`random_state=42`) of the 200-record dataset, scales numeric features, and one-hot encodes categorical features. It excludes `customer_id`, `income`, and `default_flag` from the model inputs.

The saved notebook outputs report:

| Model | Saved test accuracy | Test-set size |
| --- | --- | --- |
| XGBoost | 1.00 | 40 |
| Random Forest | 1.00 | 40 |
| Logistic Regression | 0.97 (rounded report) | 40 |

These are **not validated production metrics**. The test set is small, the data origin and sampling process are not documented, and nearly perfect scores warrant investigation for label construction, overly easy separation, and generalization. There is no cross-validation report, independent external evaluation, deployed model endpoint, or demonstrated monitoring workflow in this repository.

## Observations from the included sample

The saved SQL notebook shows **50 defaults out of 200 records (25%)**. In its employment-type grouping, 50 of 60 contract records are labeled as defaults (83.33%), compared with 0 recorded defaults among the 65 business and 75 salaried records. This striking separation may reflect how the sample was assembled; it is **not evidence of a generalizable relationship** between employment type and default risk.

The SQL notebook also explores score bands and city distributions. These analyses are descriptive and should not be treated as causal conclusions or approval-policy recommendations.

## Power BI dashboard

A Power BI report and four preview images are committed:

![Power BI dashboard — screenshot 1](powerbi/Screenshot01.png)
![Power BI dashboard — screenshot 2](powerbi/Screenshot02.png)
![Power BI dashboard — screenshot 3](powerbi/Screenshot03.png)
![Power BI dashboard — screenshot 4](powerbi/Screenshot04.png)

Open `powerbi/credit_risk_dashboard.pbix` in Power BI Desktop to inspect the report. Refreshing the data may require reconnecting its source. The repository does not include a Power BI Service deployment configuration.

## Run locally

From the repository root, use Python 3 and a virtual environment:

```bash
git clone https://github.com/sangammis/credit-risk_analytics.git
cd credit-risk_analytics
python3 -m venv .venv
source .venv/bin/activate
python -m pip install pandas numpy
python src/credit_script.py
```

The script reads `data/loan_customers.csv`, writes `data/processed_loan_customers.csv`, and logs to `logs/pipeline.log`. Run it from the repository root because the script uses relative paths.

To explore the notebooks, install their additional dependencies:

```bash
python -m pip install jupyter matplotlib seaborn scikit-learn xgboost
jupyter notebook
```

Open the notebooks from their respective `notebooks/` or `sql/` folders so their relative CSV paths resolve. The SQLite notebook uses the standard-library `sqlite3` module; its database path is relative to the working directory.

### Optional S3 scripts

`src/pipeline.py` writes CSV to an S3 path, while `src/pipeline-parquet.py` writes Parquet. Both define a bucket and object paths directly in the scripts. Their use requires appropriate AWS credentials, S3 permissions, and pandas-compatible S3 support (for example `s3fs`); Parquet output also needs an engine such as `pyarrow`.

The committed log includes a successful S3-targeted CSV processing run on **March 28, 2026**, but its output path differs from the path in the currently committed `src/pipeline.py`. This log is historical evidence, **not** proof that either current S3 script is independently reproducible or that Glue, Athena, Databricks, or Snowflake is deployed.

## Repository structure

```text
credit-risk_analytics/
├── data/
│   ├── loan_customers.csv
│   ├── loan_customers_cleaned.csv
│   └── processed_loan_customers.csv
├── logs/
│   └── pipeline.log
├── notebooks/
│   ├── credit_risk_eda.ipynb
│   └── modeling_credit_risk.ipynb
├── powerbi/
│   ├── credit_risk_dashboard.pbix
│   └── Screenshot01.png ... Screenshot04.png
├── sql/
│   ├── Database/loan_customers_db
│   ├── credit_risk_analysis.sql
│   ├── credit_risk_data_modeling.sql
│   └── sql_analysis.ipynb
└── src/
    ├── credit_script.py
    ├── pipeline.py
    └── pipeline-parquet.py
```

## Limitations and next steps

- Fix the employment-dimension join inconsistency and the ambiguous city/score SQL aggregation.
- Add automated ETL tests, input-contract validation, and zero-denominator guards for ratios.
- Standardize credit-score bands across SQL, notebooks, and dashboards.
- Document the dataset source and evaluate models on independent data; investigate the unusually high test scores before drawing lending conclusions.
- Add dependency pinning, reproducible execution instructions, and automated CI checks.
- Add infrastructure and executable integration code **before** describing any future Databricks/Delta Lake, Snowflake, Glue, Athena, or scheduled pipeline as implemented.

**Purpose:** An educational/portfolio analytics implementation, not a validated underwriting model or lending-decision recommendation.
