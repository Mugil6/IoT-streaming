\# Crop Health IoT: High-Scale Streaming \& Stateful Analytics



A production-grade streaming Lakehouse pipeline designed to handle high-velocity IoT telemetry. This project focuses on overcoming distributed computing bottlenecks like the \*\*Small File Problem\*\* and managing memory for \*\*Stateful Aggregations\*\*.



\## 🏗️ Architecture

The pipeline follows a \*\*Medallion Architecture\*\* to ensure data quality and reliability:

\* \*\*Bronze:\*\* Raw JSON telemetry captured via \*\*Databricks Auto Loader\*\*.

\* \*\*Silver:\*\* Schema enforcement, deduplication, and data cleaning.

\* \*\*Gold:\*\* Stateful windowed aggregations for real-time crop health monitoring.



\## 🚀 Key Technical Achievements



\### 1. Optimized "Small File" Ingestion

\* Leveraged \*\*Auto Loader\*\* with tuned `maxFilesPerTrigger` to manage metadata overhead.

\* \*\*Result:\*\* Processed \*\*3,200+ micro-files\*\* with \*\*zero disk spill\*\*, maintaining 100% in-memory efficiency.



\### 2. Stateful Windowing \& Watermarking

\* Implemented \*\*5-minute Sliding Windows\*\* to smooth erratic sensor jitter.

\* Utilized \*\*10-minute Watermarking\*\* to manage late-arriving data and efficiently reclaim \*\*State Store\*\* memory.

\* \*\*Result:\*\* Stabilized telemetry trends across 10+ concurrent device arrays.



\## 📊 Results \& Metrics

\* \*\*Total Records:\*\* 4,580+ ingested.

\* \*\*Ingestion Profile:\*\* 3,225 files (1.31 MB total) processed in a single burst.

\* \*\*Performance:\*\* Zero bytes spilled to disk during peak throughput.



\## 🛠️ Tech Stack

Spark Structured Streaming, Delta Lake, Auto Loader, PySpark, Databricks Unity Catalog.

