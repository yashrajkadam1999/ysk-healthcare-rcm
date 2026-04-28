# Healthcare RCM - Azure Data Engineering Project
### My Notes | Yashraj Kadam | CCS Global Tech

---

## 1. Domain Overview

### What is RCM?
RCM stands for Revenue Cycle Management. It is basically how a hospital manages its money -- starting from when a patient books an appointment, all the way until the hospital gets paid.

The flow goes like this:
1. Patient comes in -- hospital collects patient details and insurance info. This tells them who will pay -- insurance, patient, or both.
2. Doctor provides the service.
3. Hospital creates a bill. Say the total is $20,000.
4. Hospital sends a claim to the insurance company. Insurance can pay full, partial, or reject it. Example -- insurance pays $15,000, patient owes $5,000.
5. Hospital follows up to collect the remaining amount from the patient.
6. Hospital tracks all this to stay financially healthy.

### Key Financial Concepts
- AR (Accounts Receivable) -- money that people OWE the hospital (patients + insurance). This is what we are focused on.
- AP (Accounts Payable) -- money the hospital OWES others (doctors, staff, suppliers).

### Why Patient Payment is a Risk
Sometimes the patient ends up carrying most of the bill -- when they have low-coverage insurance, go to private clinics, or have deductibles. The probability of collecting drops over time:
- 30 days old -- 93% chance
- 60 days old -- 85% chance
- 90 days old -- 73% chance

### KPIs We Are Building Towards
1. AR > 90 Days -- what % of total outstanding money is older than 90 days. Target: below 20%.
   Example: Total AR = $1,000,000. Amount older than 90 days = $200,000. KPI = 20%.

2. Days in AR -- on average, how many days does it take to collect money. Target: below 45 days.
   Example: Total AR = $400,000. Hospital collects $10,000 per day. Days in AR = 40 days.

---

## 2. Data Sources

Two hospitals in scope: ysk-hospital-a (hos-a) and ysk-hospital-b (hos-b).

| Source | Type | Content |
|---|---|---|
| EMR (Electronic Medical Records) | Azure SQL Database | Patients, Providers, Departments, Transactions, Encounters |
| Payor Files (Claims + CPT) | Flat files (CSV) | Insurance claim records, dropped monthly into landing zone |
| NPI Codes | Public API | National Provider Identifier -- maps who the provider is |
| ICD Codes | Public API | Diagnosis codes -- what was wrong with the patient |
| CPT Codes | Flat file | Procedure codes -- what was done to the patient |

ICD code = diagnosis (e.g. J18.9 = Pneumonia). CPT code = procedure (e.g. 99213 = office visit).

---

## 3. Architecture -- Medallion Pattern

Data flows through 4 zones, each one cleaner and more structured than the previous.

```
Landing --> Bronze --> Silver --> Gold
```

| Zone | Format | Who Uses It | What Happens |
|---|---|---|---|
| Landing | CSV | -- | Raw drop zone. Payor and CPT files land here monthly. |
| Bronze | Parquet | Data Engineers | Source of truth. Raw data, no transformation. |
| Silver | Delta Tables | Data Scientists, Analysts | Cleaned, CDM applied, quality checks, SCD2. |
| Gold | Delta Tables | Business Users, Reporting | Fact and dimension tables for KPIs. |

- Parquet = columnar file format. Faster to query, smaller than CSV.
- Delta Table = Parquet with extra features -- update, delete, version history, rollback. Used in Databricks.
- configs container sits outside the medallion layers -- it's just a utility container holding the load_config.csv for ADF.

---

## 4. Azure Services Used

| Service | Role |
|---|---|
| Azure Data Lake Storage Gen2 (ADLS) | Stores all layers -- landing, bronze, silver, gold, configs |
| Azure SQL Database | EMR source data for both hospitals |
| Azure Data Factory (ADF) | Ingestion pipelines -- moves EMR data to bronze |
| Azure Databricks | Transformation -- bronze to silver to gold |
| Azure Key Vault | Stores credentials securely |

---

## 5. Gold Layer -- Star Schema (Target Output)

This is what the reporting team will query to build AR KPIs.

**fact_transactions** -- one row per transaction. Financial data.
Columns: Transaction_ID, Patient_ID, Dept_ID, Provider_ID, ICD_Code, Encounter_ID, Claims_ID, Payor_Name, Service_Date, Charge_Amt, Payor_Paid_Amt, Adjustment_Amt, Patient_Paid_Amt, Claim_Date, Paid_Date, Data_Source

**Dimension tables:**
- dim_patient: PatientID, FirstName, LastName, DOB, Gender, Data_Source
- dim_department: Dept_ID, Name, Data_Source
- dim_provider: Provider_ID, Provider_Name, NPI, Dept_ID, Data_Source
- dim_diagnosis: ICD_Code, Description
- dim_npi: NPI, FirstName, LastName, Position, Organisation_Name

---

## 6. Part 1 -- Azure Setup + EMR Bronze Layer

### Step 1 -- Storage Account (Done)

- Resource Group: E2EProjectsGroup
- Storage account: yskadlsdev (ADLS Gen2, hierarchical namespace enabled)
- Containers: landing, bronze, silver, gold, configs

Hierarchical namespace = folders behave like real folders, not just path prefixes. Required for Databricks and ADF.

Inside configs container, created emr folder and uploaded load_config.csv -- this tells the pipeline what to load, how, and where.

### Step 2 -- Azure SQL Databases (Done)

- Server: newsqlserver12.database.windows.net (Central US)
- Database 1: ysk-hospital-a
- Database 2: ysk-hospital-b
- Tier: Basic, 2 GB, Development, Locally-redundant backup

Both databases hold 5 EMR tables: Patients, Providers, Departments, Transactions, Encounters.

### Step 3 -- Azure Databricks (Done)

- Workspace: ysk-healthcare-adb-dev (E2EProjectsGroup, Central US, Premium tier)
- Standard tier is deprecated -- Premium is the only supported option now
- Cluster: ysk-healthcare-cluster
  - Runtime: 17.3 LTS (Spark 4.0, Scala 2.13)
  - Node: Standard_D4ds_v4 (16 GB, 4 cores), Single node
  - Photon: off, Terminate after 10 minutes
  - Cluster ID: 0421-205423-eh5jy7bw

Generated access token from Databricks (Settings -> Developer -> Access Tokens). Used by ADF databricks_ls linked service.

Created audit table in Databricks notebook (SQL):

```sql
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.load_logs (
id BIGINT GENERATED ALWAYS AS IDENTITY,
data_source STRING,
tablename STRING,
numberofrowscopied INT,
watermarkcolumnname STRING,
loaddate TIMESTAMP
);
```

This table tracks every pipeline run. ADF writes a row after every load. Incremental pipeline reads from it to get the last load date (watermark).

### Step 4 -- ADF and Linked Services (Done)

- ADF: ysk-healthcare-adf-dev

Three linked services:
1. hos_a_sql_ls -- Azure SQL DB. Parameterized db_name. Auth: SQL auth, sqladmin. Server: newsqlserver12.database.windows.net.
2. adls_ls -- ADLS Gen2 (yskadlsdev). Auth: Account key (moved to Key Vault in Step 9).
3. databricks_ls -- Databricks Delta Lake. Auth: Access token (moved to Key Vault in Step 9). Domain: https://adb-7405612046540673.13.azuredatabricks.net. Cluster: 0421-205423-eh5jy7bw.

### Step 5 -- ADF Datasets (Done)

Four datasets, all parameterized:
1. hos_a_sql_ds -- Azure SQL DB. Parameters: db_name, schema_name, table_name.
2. generic_adls_flatFile_ds -- DelimitedText on ADLS Gen2. Parameters: container, file_path, file_name.
3. generic_adls_parquetFile_ds -- Parquet on ADLS Gen2. Parameters: container, file_path, file_name. Compression: snappy.
4. databricks_delta_ds -- Databricks Delta Lake. Parameters: schema_name, table_name.

### Step 6 -- Metadata-Driven Pipeline Config (Done)

load_config.csv (configs/emr/load_config.csv) tells ADF what to load:

| database | datasource | tablename | loadtype | watermark | is_active | targetpath |
|---|---|---|---|---|---|---|
| ysk-hospital-a | hos-a | dbo.encounters | Incremental | ModifiedDate | 1 | hosa |
| ysk-hospital-a | hos-a | dbo.patients | Incremental | ModifiedDate | 1 | hosa |
| ysk-hospital-a | hos-a | dbo.transactions | Incremental | ModifiedDate | 1 | hosa |
| ysk-hospital-a | hos-a | dbo.providers | Full | | 1 | hosa |
| ysk-hospital-a | hos-a | dbo.departments | Full | | 1 | hosa |
| ysk-hospital-b | hos-b | dbo.encounters | Incremental | ModifiedDate | 1 | hosb |
| ysk-hospital-b | hos-b | dbo.patients | Incremental | Updated_Date | 1 | hosb |
| ysk-hospital-b | hos-b | dbo.transactions | Incremental | ModifiedDate | 1 | hosb |
| ysk-hospital-b | hos-b | dbo.providers | Full | | 1 | hosb |
| ysk-hospital-b | hos-b | dbo.departments | Full | | 1 | hosb |

- Full load = load all rows every time. Used for small, stable tables (providers, departments).
- Incremental = only load new/changed rows since last run using watermark column. Used for large, growing tables.
- is_active = 1 means process, 0 means skip.

### Step 7 -- ADF Pipeline (Done)

**Outer pipeline: pl_emr_src_to_bronze**
- Lookup (Lkp_EMR_Configs): reads load_config.csv, returns all 10 rows
- ForEach (ForEach1): loops over each row sequentially
  - If Condition3 (@equals(item().is_active,'1')): checks is_active flag
    - True: Execute pipeline1 (inner pipeline)
    - False: skip

**Inner pipeline: pipeline1**
- Receives config row values as parameters (database, tablename, datasource, watermark, targetpath, loadtype)
- Get Metadata (File_Exists): checks if parquet already exists in bronze
- If Condition2: if file exists, Archive_File copies it to archive folder with date path
- If Condition1 (@equals(pipeline().parameters.loadtype,'Full')):
  - True (Full): Full_load_CP copies all rows, insert_logs_full_load logs to audit
  - False (Incremental): fetch_logs gets last load date, incremental_load_CP copies new rows, Insert_logs_inc_load logs to audit

Issues fixed during pipeline run:
- ForEach Items expression was wrong -- fixed to @activity('Lkp_EMR_Configs').output.value
- MetadataChangedException -- caused by parallel writes to audit table. Fixed by setting ForEach to Sequential.
- item().table_name vs item().tablename -- corrected to match config column name.

Pipeline ran successfully. EMR data from both hospitals is now in bronze as parquet files.

### Step 8 -- EMR Data Seeding (Done)

Created temporary container emr-seed to seed the SQL databases:
- emr-seed/hos-a/ -- 5 CSV files for ysk-hospital-a
- emr-seed/hos-b/ -- 5 CSV files for ysk-hospital-b

Created seed_config.csv in configs/emr-seedConfig/. Built metadata-driven seeding pipeline pl_emr_seed to load all CSVs into both SQL databases. Ran successfully -- all 5 tables populated in both hospitals.

---

## 7. Part 2 -- Bronze Completion + Silver + Gold + Enhancements

### Step 1 -- Landing Zone: Payor + CPT Files (Done)

Uploaded payor and CPT files to landing container:
```
landing/
|-- claims/
    |-- hospital1_claim_data.csv
    |-- hospital2_claim_data.csv
|-- cpt/
    |-- cptcodes.csv
```

### Step 2 -- Bronze: Payor Files + CPT (Done)

Databricks notebook: 1_bronze_payor_cpt

Read claims CSVs from landing, wrote to bronze as parquet.

Claims schema (both hospitals): ClaimID, TransactionID, PatientID, EncounterID, ProviderID, DeptID, ServiceDate, ClaimDate, PayorID, ClaimAmount, PaidAmount, ClaimStatus, PayorType, Deductible, Coinsurance, Copay, InsertDate, ModifiedDate

CPT schema: Procedure Code Category, CPT Codes, Procedure Code Descriptions, Code Status

Output: bronze/claims/hospital1_claim_data, bronze/claims/hospital2_claim_data, bronze/cpt/cptcodes (all parquet)

### Step 3 -- Bronze: NPI + ICD Codes (Done)

Databricks notebook: 2_bronze_npi_icd

ICD Codes -- API: https://clinicaltables.nlm.nih.gov/api/icd10cm/v3/search
- Schema: icd_code, description
- Output: bronze/icd_codes (parquet) -- 500 records

NPI Codes -- API: https://npiregistry.cms.hhs.gov/api/
- Parameters: last_name=smith, limit=200, enumeration_type=NPI-1
- Schema: npi, first_name, last_name, organization_name, enumeration_type
- Output: bronze/npi_codes (parquet) -- 200 records

Note: NPI API data is limited -- lots of nulls expected when joining in gold. This is expected.

### Step 4 -- Silver Layer (Done)

Three things happen in silver for every table: CDM mapping, quality checks, SCD2.

CDM = both hospitals have different column names. We map them to one standard schema.
Quality checks = flag bad records with is_quarantined = true.
SCD2 = track historical changes. Columns added: inserted_date, modified_date_scd, is_current, is_quarantined.

| Notebook | Table | Records | Type | Notes |
|---|---|---|---|---|
| 3_silver_patients | patients | 10000 | SCD2 | Hos-A (PatientID/FirstName) and Hos-B (ID/F_Name) mapped to common schema |
| 4_silver_transactions | transactions | 20000 | SCD2 | Same schema both hospitals |
| 5_silver_encounters | encounters | 20000 | SCD2 | Same schema both hospitals |
| 6_silver_providers | providers | 55 | Full refresh | No SCD2 |
| 7_silver_departments | departments | 40 | Full refresh | No SCD2 |
| 8_silver_claims | claims | 20000 | SCD2 | Same schema both hospitals |
| 9_silver_cpt | cpt | 1161 | SCD2 | Column names cleaned (spaces removed) |
| 10_silver_icd | icd_codes | 500 | SCD2 | Clean schema |
| 11_silver_npi | npi_codes | 200 | SCD2 | Clean schema |

All 0 quarantined -- expected since faker data is well-formed.

### Step 5 -- Gold Layer (Done)

Databricks notebook: 12_gold

Read all silver tables filtering is_current = true and is_quarantined = false. Built star schema.

Dimension tables:
- dim_patient: 10000 records
- dim_department: 40 records
- dim_provider: 55 records
- dim_diagnosis: 500 records
- dim_npi: 200 records

fact_transactions: 20000 records. Joined transactions with claims (deduplicated by taking latest ClaimDate per TransactionID to handle many-to-many). All gold tables written as Delta tables.

Note: Provider_ID format mismatch between fact and dim_provider -- faker data generates different ID formats across tables. Nulls in joins are expected.

### Step 9 -- GitHub Sync (Done)

Created GitHub repo: ysk-healthcare-rcm (Private)

Generated GitHub personal access token and linked Databricks to GitHub via Settings -> Linked accounts -> Git integration.

Added repo in Databricks under Repos, cloned all 12 notebooks into it:
- 1_bronze_payor_cpt, 2_bronze_npi_icd
- 3_silver_patients, 4_silver_transactions, 5_silver_encounters
- 6_silver_providers, 7_silver_departments, 8_silver_claims
- 9_silver_cpt, 10_silver_icd, 11_silver_npi
- 12_gold

Committed and pushed to main branch with message: Initial commit -- Healthcare RCM notebooks.

- Key Vault: ysk-healthcare-kv (E2EProjectsGroup, Central US, Standard)
- Secrets: ysk-adls-access-key, ysk-adb-token
- ADF and Databricks given Key Vault Secrets User role
- ADF linked service: ysk_keyvault_ls
- adls_ls and databricks_ls updated to reference Key Vault secrets
- Databricks secret scope: ysk-hc-kv
- All 12 notebooks updated to use dbutils.secrets.get instead of hardcoded key

No hardcoded credentials anywhere in the project.

---

## Progress Tracker

**Part 1 -- EMR Bronze Layer**

| Phase | Status |
|---|---|
| Domain + problem statement | Done |
| Architecture design | Done |
| Step 1 -- Storage Account (yskadlsdev) | Done |
| Step 2 -- Azure SQL DB (ysk-hospital-a, ysk-hospital-b) | Done |
| Step 3 -- Azure Databricks (ysk-healthcare-adb-dev) | Done |
| Step 4 -- ADF + Linked Services | Done |
| Step 5 -- ADF Datasets | Done |
| Step 6 -- Metadata-Driven Pipeline Config | Done |
| Step 7 -- ADF Pipeline (pl_emr_src_to_bronze + pipeline1) | Done |
| Step 8 -- EMR Data Seeding | Done |

**Part 2 -- Bronze Completion + Silver + Gold + Enhancements**

| Phase | Status |
|---|---|
| Step 1 -- Landing Zone: Payor + CPT files | Done |
| Step 2 -- Bronze: Payor + CPT (Databricks) | Done |
| Step 3 -- Bronze: NPI + ICD (API) | Done |
| Step 4 -- Silver Layer (CDM + Quality + SCD2) | Done |
| Step 5 -- Gold Layer (Fact + Dims) | Done |
| Step 6 -- Key Vault | Done |
| Step 7 -- Pipeline Parallelism | Pending |
| Step 8 -- Unity Catalog | Pending |
| Step 9 -- GitHub Sync | Done |

---

Note: All data in this project is generated using the faker module. Some joins will return nulls -- that is expected.
