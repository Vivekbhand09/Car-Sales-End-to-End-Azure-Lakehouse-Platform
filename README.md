# 🚗 Car Sales: End-to-End Azure Lakehouse Platform

Architected an Azure lakehouse that turns raw car sales data from GitHub into an analytics-ready star schema, using ADF, Azure SQL DB, ADLS Gen2, Azure Databricks, Delta Lake and Unity Catalog, with medallion layering, watermark-based incremental loading, SCD Type 1 dimensions and keyless, governed storage access.

![Azure](https://img.shields.io/badge/☁️_Microsoft_Azure-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Data Factory](https://img.shields.io/badge/🏭_Data_Factory-0062AD?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Azure SQL](https://img.shields.io/badge/🗃️_Azure_SQL_DB-CC2927?style=for-the-badge&logo=microsoftazure&logoColor=white)
![ADLS Gen2](https://img.shields.io/badge/🗄️_ADLS_Gen2-00A4EF?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/🧱_Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/⚡_PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/🔺_Delta_Lake-00ADD4?style=for-the-badge&logo=delta&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/🛡️_Unity_Catalog-5E5E5E?style=for-the-badge&logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/🐍_Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![T-SQL](https://img.shields.io/badge/🧮_T--SQL-4B5563?style=for-the-badge)
![Medallion](https://img.shields.io/badge/🥉🥈🥇_Medallion-8A2BE2?style=for-the-badge)
![Star Schema](https://img.shields.io/badge/⭐_Star_Schema-F2C811?style=for-the-badge)
![GitHub](https://img.shields.io/badge/🌿_GitHub-181717?style=for-the-badge&logo=github&logoColor=white)

---

## 🎯 Project Summary

This platform turns raw car sales data into curated tables for business reporting:

1. 🚚 **Seed** Azure SQL DB from GitHub with a parameterised ADF pipeline
2. 💧 **Load** only new records to Bronze using a watermark
3. 🧹 **Refine** the data in the Silver layer
4. 🥇 **Model** four dimensions and one fact table in Gold
5. 📊 **Serve** a star schema that is ready for Power BI

### 📂 Data

| Column group | Columns |
|---|---|
| 🔑 Business keys | `Branch_ID`, `Dealer_ID`, `Model_ID`, `Date_ID` |
| 📈 Measures | `Revenue`, `Units_Sold` |
| 🏷️ Descriptions | `BranchName`, `DealerName`, `Product_Name` |
| 📅 Calendar | `Day`, `Month`, `Year` |

---

## 🏛️ Solution Architecture

```mermaid
flowchart LR
    GH["🌐 GitHub<br/>Car sales data"] --> P1["🏭 ADF<br/>source_prep"]
    P1 --> SQL[("🗃️ Azure SQL DB")]
    SQL --> P2["🏭 ADF<br/>Incremental_Load"]
    P2 --> B[("🥉 Bronze<br/>Parquet")]
    B --> NB["⚡ Silver_Notebook"] --> S[("🥈 Silver<br/>Parquet")]
    S --> GN["⚡ Gold notebooks"] --> G[("🥇 Gold<br/>Delta star schema")]
    G --> BI["📊 Power BI ready"]
    UC["🛡️ Unity Catalog<br/>Access Connector"] -.governs.-> B
    UC -.governs.-> S
    UC -.governs.-> G
```

![Project Screenshot](utils/overview.png)

### 🧩 Component responsibilities

| Component | Role |
|---|---|
| **ADLS Gen2** `vivstandardisedzone` | Data lake with `bronze`, `silver`, `gold` containers |
| **Azure SQL Database** | Source table, watermark table and stored procedure |
| **Azure Data Factory** | Ingestion, incremental logic, triggering Databricks |
| **Azure Databricks** | Spark compute, notebooks and jobs |
| **Unity Catalog** | Metastore, catalog and external locations |
| **Access Connector** | Managed identity for storage access |
| **Delta Lake** | ACID table storage for Gold |

![Project Screenshot](utils/resources.png)

### 🧱 Design principles

- **Medallion layering:** each layer has one clear job.
- **Incremental by design:** a watermark limits each load to new data.
- **Parameterised datasets:** one definition serves different files or tables.
- **No stored storage keys:** Databricks reaches the lake with a managed identity.
- **Right tool per job:** ADF moves data, Databricks transforms it.

---

## ☁️ Phase 1: Azure Foundation

I created the storage account, Data Factory, SQL Database, Databricks workspace and Access Connector.

```
vivstandardisedzone
├── bronze    ← incremental data from SQL DB
├── silver    ← transformed data
└── gold      ← dimensions and fact (Delta)
```

<details>
<summary>🔬 <b>Deep dive: why ADLS Gen2 and <code>abfss://</code></b></summary>

- **Hierarchical namespace** provides real directories, atomic directory rename and POSIX-style ACLs.
- **`abfss://`** is the TLS-secured ABFS driver: `abfss://<container>@<account>.dfs.core.windows.net/<path>`.
- **One container per layer** gives a clean boundary for access control and lifecycle rules.

</details>

---

## 🗃️ Phase 2: Source Database

```sql
CREATE TABLE source_cars_data
(
    Branch_ID VARCHAR(200), Dealer_ID VARCHAR(200), Model_ID VARCHAR(200),
    Revenue BIGINT, Units_Sold BIGINT, Date_ID VARCHAR(200),
    Day INT, Month INT, Year INT,
    BranchName VARCHAR(2000), DealerName VARCHAR(2000), Product_Name VARCHAR(2000)
);
GO

CREATE TABLE water_table (last_load VARCHAR(2000));
GO

INSERT INTO water_table (last_load) VALUES ('0');  -- starting watermark
GO

CREATE PROCEDURE UpdateWatermarkTable
    @lastload VARCHAR(200)
AS
BEGIN
    BEGIN TRANSACTION;
        UPDATE water_table SET last_load = @lastload;
    COMMIT TRANSACTION;
END;
GO
```

![Project Screenshot](utils/db.png)

<details>
<summary>🔬 <b>Deep dive: transactions and the watermark row</b></summary>

- Transactions follow **ACID**: Atomicity, Consistency, Isolation, Durability.
- A change made after `BEGIN TRANSACTION` becomes permanent only with `COMMIT`.
- The watermark table needs one starting row, because `UPDATE` changes nothing in an empty table.

</details>

---

## 🚚 Phase 3: Initial Ingestion with `source_prep`

| Object | Type | Purpose |
|---|---|---|
| `ls github` | Linked service, HTTP | GitHub base URL |
| Azure SQL linked service | Linked service | Connects to the database |
| `ds_git` | Dataset, HTTP | File name passed as a parameter |
| `ds_sqlDb` | Dataset, Azure SQL | Table name passed as a parameter |
| `copy git data` | Copy activity | GitHub → `source_cars_data` |

```mermaid
flowchart LR
    GH["🌐 ds_git"] --> CP["📋 copy git data"] --> SQL[("🗃️ ds_sqlDb")]
```

![source_prep pipeline](utils/source_prep.png)

<details>
<summary>🔬 <b>Deep dive: ADF building blocks</b></summary>

| Concept | Meaning |
|---|---|
| **Linked service** | Connection details |
| **Dataset** | The data being read or written |
| **Activity** | A unit of work |
| **Pipeline** | A group of activities |
| **Integration Runtime** | Compute that performs the data movement |

</details>

---

## 💧 Phase 4: Bronze, Incremental Load with a Watermark

```mermaid
flowchart LR
    A["🔍 Last Load"] --> C["📋 Copy_Incremental_Data"]
    B["🔍 Current Load"] --> C
    C --> D["💾 Watermark_Update"]
    D --> E["🧱 Cars_Data_Model job"]
```

![Incremental_Load pipeline](utils/incremental_load.png)

| Step | Activity | What it does |
|---|---|---|
| 1 | **Lookup** `Last Load` | Reads the previous watermark |
| 2 | **Lookup** `Current Load` | Captures the highest `Date_ID` |
| 3 | **Copy** | Moves the new window to `bronze/rawData` as Parquet |
| 4 | **Stored procedure** | Saves the new watermark |
| 5 | **Databricks job** | Starts the transformations |

```sql
-- Last Load
SELECT * FROM water_table;

-- Current Load
SELECT MAX(Date_ID) AS max_date FROM source_cars_data;

-- Copy_Incremental_Data
SELECT * FROM source_cars_data
WHERE Date_ID > '@{activity('Last Load').output.value[0].last_load}'
  AND Date_ID <= '@{activity('Current Load').output.value[0].max_date}'
```

```text
lastload : @activity('Current Load').output.value[0].max_date
```

<details>
<summary>🔬 <b>Deep dive: watermarking</b></summary>

| Topic | Behaviour |
|---|---|
| **Fixed window** | The upper limit is captured before the copy starts |
| **Lookup output** | `output.value[0]` applies when *First row only* is off |
| **Text comparison** | `Date_ID` sorts alphabetically, so IDs need one prefix and zero-padded length |
| **Limits** | Deletes, and updates to already loaded rows, are not detected |
| **Alternative** | Change Data Capture tracks inserts, updates and deletes |
| **Bronze files** | Each incremental file needs a unique name, so history is kept |

</details>

---

## 🔐 Phase 5: Governance and Secure Access

1. Created the **Access Connector**
2. Granted it **Storage Blob Data Contributor** on the storage account
3. Created a **Unity Catalog metastore** and a storage credential
4. Registered three **external locations**
5. Created an all-purpose cluster: **18 LTS (Scala 2.13, Spark 4.1.0)**, `Standard_D4ds_v5`

```
abfss://bronze@vivstandardisedzone.dfs.core.windows.net/
abfss://silver@vivstandardisedzone.dfs.core.windows.net/
abfss://gold@vivstandardisedzone.dfs.core.windows.net/
```

```sql
CREATE CATALOG cars_catalog;
CREATE SCHEMA cars_catalog.silver;
CREATE SCHEMA cars_catalog.gold;
```

<details>
<summary>🔬 <b>Deep dive: the Unity Catalog access chain</b></summary>

```mermaid
flowchart LR
    U["User or job"] --> UC["Privilege check"] --> EL["External location"] --> SC["Storage credential"] --> AC["Access Connector"] --> ST[("ADLS Gen2")]
```

- A **storage credential** wraps the managed identity; an **external location** binds it to a path.
- Tables follow the three-level namespace `catalog.schema.table`.
- A managed identity means there is **no client secret to store or rotate**.

</details>

---

## 🥈 Phase 6: Silver Transformation

![Cluster](utils/cluster.png)

```python
df = spark.read.format('parquet') \
    .load("abfss://bronze@vivstandardisedzone.dfs.core.windows.net/rawData")

df = df.withColumn("Model_Category", split(col("Model_ID"), "-").getItem(0))
df = df.withColumn("RevPerUnit", col("Revenue") / col("Units_Sold"))

df.write.format('parquet').mode('overwrite') \
    .save("abfss://silver@vivstandardisedzone.dfs.core.windows.net/carsData")
```

<details>
<summary>🔬 <b>Deep dive: how Spark runs this</b></summary>

- `withColumn` is a **transformation**: it only builds a plan.
- A write or `display` is an **action**, which runs the plan.
- The **Catalyst optimizer** plans the chain as a whole.
- `overwrite` rebuilds Silver from all of Bronze on every run.

</details>

---

## 🥇 Phase 7: Gold, Star Schema

### 7.1 Dimensions with SCD Type 1

| Notebook | Table | Attributes |
|---|---|---|
| `Gold_Dim_Branch` | `dim_branch` | `Branch_ID`, `BranchName` |
| `Gold_Dim_Dealer` | `dim_dealer` | `Dealer_ID`, `DealerName` |
| `Gold_Dim_Model` | `dim_model` | `Model_ID`, `Model_Category` |
| `Gold_Dim_Date` | `dim_date` | `Date_ID` |

```python
# split new and existing records
df_filter = df_src.join(df_sink, df_src['Branch_ID'] == df_sink['Branch_ID'], 'left') \
    .select(df_src['Branch_ID'], df_src['BranchName'], df_sink['dim_branch_key'])

df_filter_old = df_filter.filter(df_filter['dim_branch_key'].isNotNull())
df_filter_new = df_filter.filter(df_filter['dim_branch_key'].isNull())

# surrogate keys continue from the current maximum
df_filter_new = df_filter_new.withColumn(
    'dim_branch_key', max_value + monotonically_increasing_id())

df_final = df_filter_old.union(df_filter_new)

# upsert
delta_tbl.alias('trg') \
    .merge(df_final.alias('src'), "trg.dim_branch_key == src.dim_branch_key") \
    .whenMatchedUpdateAll() \
    .whenNotMatchedInsertAll() \
    .execute()
```

> ⚠️ Run with `incremental_load = 0` the first time and `1` on every later run, otherwise new keys restart at 1.

### 7.2 Fact table

`Gold_Fact_Sales` joins Silver to the four dimensions and upserts `fact_sales` on the four surrogate keys.

```mermaid
erDiagram
    DIM_BRANCH ||--o{ FACT_SALES : has
    DIM_DEALER ||--o{ FACT_SALES : has
    DIM_MODEL  ||--o{ FACT_SALES : has
    DIM_DATE   ||--o{ FACT_SALES : has
    FACT_SALES {
        bigint dim_branch_key FK
        bigint dim_dealer_key FK
        bigint dim_model_key FK
        bigint dim_date_key FK
        bigint Revenue
        bigint Units_Sold
        double RevPerUnit
    }
    DIM_BRANCH {
        bigint dim_branch_key PK
        string Branch_ID
        string BranchName
    }
    DIM_DEALER {
        bigint dim_dealer_key PK
        string Dealer_ID
        string DealerName
    }
    DIM_MODEL {
        bigint dim_model_key PK
        string Model_ID
        string Model_Category
    }
    DIM_DATE {
        bigint dim_date_key PK
        string Date_ID
    }
```

<details>
<summary>🔬 <b>Deep dive: dimensional modelling</b></summary>

| Concept | Meaning |
|---|---|
| **SCD Type 1** | Overwrites old values, keeps no history |
| **SCD Type 2** | Adds a new row, keeps full history |
| **Surrogate key** | Warehouse key, independent of source IDs |
| **Additive measure** | `Revenue`, `Units_Sold` can be summed |
| **Non-additive measure** | `RevPerUnit`: use `SUM(Revenue) / SUM(Units_Sold)` |
| **Grain** | Fact merge expects one row per branch, dealer, model and date |

`monotonically_increasing_id()` produces unique keys, but not necessarily consecutive ones.

</details>

---

## 🤖 End-to-End Orchestration

```mermaid
flowchart LR
    S["🥈 Silver_Notebook"] --> A["📅 Gold_Dim_Date"]
    S --> B["🤝 Gold_Dim_Dealer"]
    S --> C["🚙 Gold_Dim_Model"]
    S --> D["🏢 Gold_Dim_Branch"]
    A --> F["⭐ Gold_Fact_Sales"]
    B --> F
    C --> F
    D --> F
```

![Cars_Data_Model job](utils/job.png)

```mermaid
sequenceDiagram
    participant ADF as 🏭 Incremental_Load
    participant SQL as 🗃️ Azure SQL DB
    participant Lake as 🥉 Bronze
    participant Job as 🧱 Cars_Data_Model
    ADF->>SQL: Read old and new watermark
    ADF->>Lake: Copy new records
    ADF->>SQL: Update watermark
    ADF->>Job: Trigger job
    Job->>Job: Silver, dimensions, fact
```

**A single ADF run drives everything from the database to Gold.**

---

## 📊 Business Query Example

```sql
SELECT b.BranchName,
       SUM(f.Revenue) AS total_revenue,
       SUM(f.Units_Sold) AS total_units
FROM cars_catalog.gold.fact_sales f
JOIN cars_catalog.gold.dim_branch b USING (dim_branch_key)
GROUP BY b.BranchName
ORDER BY total_revenue DESC
LIMIT 10;
```

---

## 🧰 Technical Highlights

| Area | Demonstrated |
|---|---|
| **Dynamic ingestion** | Parameterised HTTP and SQL datasets |
| **Incremental processing** | Lookups, watermark table, stored procedure |
| **Modelling** | Star schema, surrogate keys, SCD Type 1 |
| **Upserts** | Delta `MERGE` |
| **Orchestration** | ADF pipeline triggering a multi-task Databricks job |
| **Governance** | Metastore, external locations, managed identity |

---

## 🔄 End-to-End Flow

| Step | Stage | What happens |
|:---:|---|---|
| 1️⃣ | **Provision** | Create storage, Data Factory, SQL DB, Databricks and Access Connector |
| 2️⃣ | **Prepare database** | Create source table, watermark table and stored procedure |
| 3️⃣ | **Seed source** | `source_prep` copies GitHub data into Azure SQL DB |
| 4️⃣ | **Incremental ingest** | `Incremental_Load` moves only new records to Bronze |
| 5️⃣ | **Move watermark** | Stored procedure records the last loaded `Date_ID` |
| 6️⃣ | **Trigger Databricks** | ADF starts the `Cars_Data_Model` job |
| 7️⃣ | **Refine** | Silver notebook adds derived columns |
| 8️⃣ | **Model** | Gold notebooks upsert dimensions, then the fact table |
| 9️⃣ | **Consume** | Star schema is ready for the business team |

---

## 🔭 Roadmap

- [ ] Schedule the pipeline with an ADF trigger
- [ ] Detect initial or incremental mode automatically
- [ ] Process only new Bronze files in Silver
- [ ] Merge dimensions on business keys
- [ ] Add data quality checks and failure alerts
- [ ] Add CI/CD for ADF and Databricks
- [ ] Publish a Power BI dashboard

---

## 🎓 What I Learned

### 🏗️ Architecture and design thinking
- **Layers are contracts.** Bronze holds ingested data, Silver holds enriched data and Gold is what consumers read.
- **Separate orchestration from compute.** ADF decides *when* data moves; Databricks decides *how* it changes.
- **Design for reruns, not just the first run.** Watermarks, merge keys and grain decide whether a rerun is safe.

### 🏭 Azure Data Factory
- **Parameterisation** reduces duplicate datasets.
- **Lookups** pass runtime values into later activities.
- **Dependencies** ensure the watermark moves only after a successful copy.

### ⚡ Databricks and Spark
- Spark builds a plan lazily and runs it on an action.
- A multi-task job lets independent dimensions run in parallel.

### 🔐 Security and governance
- **Identity over secrets:** a managed identity removes storage keys from code.
- **Two permission planes:** Azure RBAC controls what the connector can do; Unity Catalog controls what users can do.

### 🔺 Lakehouse and serving
- Delta adds a transaction log, ACID commits and version history to the data lake.
- Gold should be shaped around business questions.

### 🧭 Architect's takeaways

| Decision | Benefit | Trade-off |
|---|---|---|
| ADF plus Databricks | Strengths of both | Two platforms to monitor |
| Watermark loading | Simple and efficient | Misses deletes and old-row updates |
| Silver overwrite | Easy to rebuild | Cost grows with history |
| SCD Type 1 | Simple dimensions | No history |
| Star schema | Easy reporting | Dimension values are repeated |

---

<div align="center">

**Built by Vivek** · Future Data Architect 🚀

</div>
