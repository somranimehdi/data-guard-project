# Data-Guard: A Resilient Medallion Pipeline & Validation Ecosystem

Data-Guard is an end-to-end data engineering platform designed with a "Defensive Engineering" philosophy. It addresses the inherent fragility of modern data pipelines by implementing a Hybrid Lambda-Medallion architecture that enforces strict data quality guardrails before ingestion into the analytical serving layer.

## Architecture & Design Philosophy

The system is built on the principle that data pipelines should not only move data but also protect its integrity. It utilizes a three-tier storage strategy (Bronze, Silver, Gold) combined with a Speed Layer for real-time validation.

### The Hybrid Lambda-Medallion Flow
1. **Bronze Layer (Persistent Source of Truth):** Raw Kafka events are persisted as immutable Parquet files. This ensures that the system can re-process historical data if business logic changes.
2. **Silver Layer (The Guardrail):** A custom validation interceptor built on Spark Structured Streaming. This layer acts as a circuit breaker, enforcing 7 business-critical rules in real-time.
3. **Gold Layer (Optimized Serving):** Validated data is aggregated and stored in DuckDB. Leveraging DuckDB’s columnar storage and Parquet-pushdown, the system provides sub-second OLAP query performance for Superset and Power BI.

##The 7 Guardrails of Data Quality

The "Silver-Guard" engine validates every record against a rigorous schema and business logic framework. Data that fails these checks is automatically diverted to a **Quarantine Sub-system** for manual inspection.

* **Geospatial Integrity:** Validates governorate names against official Tunisian ISO standards.
* **Financial Reconciliation:** Ensures `(item_price * quantity) + tax` exactly equals the `total_order_amount`.
* **Temporal Logic:** Rejects future-dated events or those exceeding a 24-hour late-arrival watermark.
* **Schema Enforcement:** Prevents downstream failures by catching unexpected column mutations.
* **Reference Integrity:** Validates `product_id` against a golden catalog in the processing stream.
* **Value Range Constraints:** Detects anomalous quantities and "fat-finger" errors.
* **Stream Deduplication:** Utilizes Spark watermarking to prevent double-counting from Kafka retries.

## Technology Stack

* **Streaming:** Apache Kafka (Message Broker)
* **Processing:** Apache Spark / PySpark (Stateful Streaming)
* **Storage:** DuckDB & Apache Parquet (Columnar OLAP)
* **Environment:** Docker & Docker-Compose (Full Containerization)
* **OS Environment:** WSL2 (Ubuntu 22.04)
* **Analytics:** Apache Superset / Microsoft Power BI

Observability & Remediation When a record enters the Quarantine Zone, the system generates a metadata flag indicating the specific guardrail that was triggered. This allows engineers to perform root-cause analysis without interrupting the production Gold layer flow, ensuring 100% uptime for business intelligence stakeholders.


## The Output

### Business Dashboad
<img width="1538" height="864" alt="image" src="https://github.com/user-attachments/assets/39e54323-2778-4cb0-9530-94f1f53aca9d" />
<img width="1533" height="861" alt="image" src="https://github.com/user-attachments/assets/a5e83cce-8cc9-4547-b048-a468daeb7e75" />

### The Quarantine Dashboard
<img width="1920" height="1080" alt="Screenshot 2026-01-21 143459" src="https://github.com/user-attachments/assets/303a6c98-348d-4957-8b2d-dbde5e173ef5" />


