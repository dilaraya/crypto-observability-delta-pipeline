# crypto observability and delta lake pipeline

this is an end-to-end data pipeline project focusing on data observability, big data scalability, and infrastructure as code principles.

## core architectural pillars

- **data observability (great expectations):** raw data is validated in-memory before reaching any target systems. it ensures the price column contains no null values and no impossible zeros. if validation fails, the pipeline halts immediately and simulates a slack alert.
- **big data scalability (delta lake):** clean data is stored in parquet-based delta lake format. to optimize future query performance, data is automatically partitioned by year, month, and day.
- **infrastructure as code (docker compose):** the relational database layer (postgresql) is fully containerized and managed via code, ensuring the entire environment can be deployed with a single command.

---

## project structure

```text
data_pipeline_project/
├── docker-compose.yml     # infrastructure definitions (postgres)
├── pipeline.py            # core etl and verification logic
├── .gitignore             # untracked data and venv paths
└── README.md              # documentation
```
