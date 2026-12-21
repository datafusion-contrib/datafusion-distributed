# DataFusion Datasets

Library and CLI for generating and preparing TPC-H, TPC-DS, and ClickBench Parquet datasets for
tests and benchmarks.

## Generating datasets

Each subcommand creates the dataset under `--root` (by default the repository's `testdata/`), in a
directory whose path records every generation parameter in a fixed order:

```
testdata/tpch_parquet/scale_factor=1/max_file_size=134217728/dictionary=pages/sorted=false/
```

The dataset path is the only output on stdout (progress goes to stderr), so it can be captured and
passed to `dfbench run --dataset`:

```shell
# TPC-H (default: --scale-factor 1)
DATASET=$(cargo run -p datafusion-datasets --release -- tpch)

# TPC-DS (default: --scale-factor 1)
DATASET=$(cargo run -p datafusion-datasets --release -- tpcds)

# ClickBench (defaults: --partition-start 0 --partition-end 100)
DATASET=$(cargo run -p datafusion-datasets --release -- clickbench)
```

Each TPC-H and TPC-DS table is generated as one ordered stream, split into `<table>/1.parquet`,
`<table>/2.parquet`, ... whenever `--max-file-size` is reached, so the file size determines how
many files a table has and every file covers a contiguous range of the generation order. Both
`tpch` and `tpcds` accept the same Parquet layout options:

| Option                     | Path key        | Default               | Meaning                                                                                                                                      |
|----------------------------|-----------------|-----------------------|----------------------------------------------------------------------------------------------------------------------------------------------|
| `-s`, `--scale-factor`, `--sf` | `scale_factor`  | `1`                   | Scale factor. Use a small value such as `0.01` for a cheap smoke generation                                                                  |
| `--max-file-size`          | `max_file_size` | `134217728` (128 MiB) | Approximate maximum bytes per file; a file can exceed it by up to one batch                                                                  |
| `--dictionary`             | `dictionary`    | `pages`               | `none` disables Parquet dictionary pages, `pages` keeps them, `arrow` also stores low-cardinality string columns as Arrow `Dictionary` types |
| `--sorted`                 | `sorted`        | `false`               | Write Parquet `sorting_columns` metadata for the columns the generator already emits in order                                                |

With `--sorted`, the sort keys declared for each table are listed in `table_columns` in
`src/tpch.rs` and `src/tpcds.rs`.

`_SUCCESS` is written once every table is complete, and rerunning a command for a complete dataset
does nothing. Any other non-empty destination, such as one left by an interrupted run, is rejected:
remove it and generate again.

## Writing datasets to S3

Pass `--root` to write the dataset under another local directory or an S3 prefix:

```shell
cargo run -p datafusion-datasets --release -- tpch --root s3://my-bucket
cargo run -p datafusion-datasets --release -- tpcds --root s3://my-bucket
cargo run -p datafusion-datasets --release -- clickbench --partition-end 1 --root s3://my-bucket
```

TPC-H and TPC-DS stream generated batches directly to Parquet in the destination. ClickBench uses
temporary storage for one partition at a time to correct its `EventDate` column.

Credentials are resolved once using the official AWS SDK credential chain, including environment
credentials, profiles, SSO, and instance roles. For SSO, sign in and select the profile before
generating:

```shell
aws sso login --profile my-profile
export AWS_PROFILE=my-profile
export AWS_REGION=us-east-1 # use your bucket's region
```

The region is read from the environment or selected profile. Credentials must remain valid for the
whole run; the generator does not refresh them. The destination bucket must already exist and
permit list, read, write, and multipart upload operations.
