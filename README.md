# NDIS open data pipeline

[![Pipeline checks](https://github.com/joakimarvidsson/aws-ndis-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/joakimarvidsson/aws-ndis-data-pipeline/actions/workflows/ci.yml)

How do you replay a public data release without counting records twice or silently replacing good data with a broken extract? This repository demonstrates the publication boundary locally and explores how to stage larger extracts in S3 for Spark.

## Run the offline snapshot

From the repository root with Python 3.11 or newer, run these commands. The sample uses only the standard library and needs no AWS credentials.

```sh
python3 -m src.sample
python3 -m unittest discover -s tests -v
```

Expected output is `Published 8 rows to outputs/participants.csv`. The tests replay reordered duplicates and verify that malformed inputs and conflicting updates leave the last successful output intact.

### What one row means

The [sample](data/sample_ndis_data.csv) contains the first eight aggregate records from the [National Disability Insurance Agency extract](https://dataresearch.ndis.gov.au/media/4144/download?attachment) for 30 September 2024. It covers the national 0–6 age band for two disability groups. The source provides the data, and the repository's MIT license applies to the code.

The ABI group has 125 active participants across all support classes. The Capital, Core and CapacityBuilding rows overlap. Adding those counts would count some participants more than once. Keep the source's `ALL` row when reporting the total.

[The loader](src/sample.py) validates the exact header, snapshot date, national scope, budget format and participant count. It removes thousands separators and keys each record by date, state, district, disability group, age band and support class. Repeated keys must agree on both measures. Sorting the keys makes reruns byte-identical. A temporary file in the destination directory lets one rename publish the complete result.

This small contract intentionally rejects suppressed or missing values. Real national extracts need explicit suppression rules and completeness checks before publication. Passing these tests cannot prove a release contains every expected group.

## Architecture and boundaries

```mermaid
flowchart LR
    A[NDIA public extracts] --> B[Checked-in snapshot]
    B --> C[Python validation and deduplication]
    C --> D[Atomic local CSV]
    A --> E[Optional batch download]
    E --> F[Raw S3 bucket]
    F --> G[pandas normalization and union]
    G --> H[Processed S3 bucket]
    H --> I[Spark trim and deduplication]
    I --> J[Parquet]
    J --> K[Analysis notebook]
```

The two paths are independent. The cloud prototype does not yet enforce the local contract.

- [Terraform](infrastructure) defines two S3 buckets. Use a unique project name, private state storage and your own access policy before deployment. Terraform state can contain operational details. Never commit it.
- [Batch ingestion](src/batch_etl.py) uses `RAW_BUCKET` and `PROCESSED_BUCKET`. It tags rows by source before concatenating extracts. Verify actual reporting dates against the files because legacy source labels can disagree with their content.
- [Spark](src/spark_transform.py) needs an S3A-enabled runtime. It overwrites the output prefix and trims every column as text. Restore explicit measure types before numerical analysis.
- [The notebook](notebooks/data_analysis.ipynb) illustrates exploratory analysis. The Python packages in `requirements.txt` are for the optional cloud and notebook paths only.

## Deployment considerations

The batch prototype can skip failed downloads and fill missing numeric values with zero. That can hide missing releases or distort suppressed counts. Before scheduling, retain separate tables by source grain, preserve nulls, validate every expected file and record input checksums. Partition larger Parquet tables by source and reporting date. Publish a manifest only after validation and retain the previous version for rollback.

Storage grows with retained snapshots. The batch path also downloads raw objects again, adding requests and transfer. Use small local fixtures during development, compact small partitions and terminate idle compute. No cloud cost or performance measurements are claimed here.

CI checks the offline path and rejects tracked state files. The infrastructure checks can also run without creating cloud resources.

```sh
terraform -chdir=infrastructure fmt -check
terraform -chdir=infrastructure init -backend=false -input=false -lockfile=readonly
terraform -chdir=infrastructure validate
```
