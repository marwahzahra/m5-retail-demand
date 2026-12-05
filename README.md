# Which stores should inventory teams check first?

*Built by Marwah Al Zahra with AI coding assistance. I defined the business question and flag rule, ran the AWS deployment, and verified the results.*

**WI_2 had the most regular sellers go a week without a sale.** Three of its 707 eligible items recorded zero units during May 16–22, 2016. CA_3 followed with two of 919. Across ten stores, the rule flagged 11 of 6,260 eligible item-store pairs (0.18%).

![Flagged items, eligible regular sellers and flagged share for all ten stores](results/store-review.png)

Start with **FOODS_1_185 at WI_2**. It sold 58 units on 23 of the preceding 28 days, then sold zero units for seven days. Check inventory history, shelf availability and assortment changes to determine what happened. M5 records sales and weekly prices. Confirming a stockout or estimating lost sales requires additional evidence.

[Store ranking](results/store_review.csv) · [11 items to investigate](results/flagged_items.csv) · [Data audit](results/audit.json)

## Verified AWS run

On December 5, 2026, the Python pipeline loaded three M5 source files into Amazon S3 and wrote ten Parquet files. Amazon Athena queried the daily sales table in the AWS Glue Data Catalog and returned **59,181,090 observations and 66,927,173 units sold**. The store-ranking query scanned 1,450,155 bytes. All ten store counts and percentages matched an independent calculation from the original CSV files.

[Store ranking exported from Athena](results/store_review.csv) · [Query used for the ranking](sql/store_review.sql)

The QuickSight dashboard is supplied as a [CloudFormation template](infra/dashboard.yml). Live dashboard deployment was deferred.

## How a store earns a flag

The unit of analysis is one item at one store. The baseline runs from April 18 to May 15, 2016, inclusive. An item qualifies if it sold on at least 21 of those 28 days and had a recorded weekly price covering every day of the baseline and review week. This rule focuses the comparison on regular sellers and excludes items missing a weekly listing. A weekly price does not establish daily availability.

A qualifying item is flagged if its total sales are zero from May 16 to May 22. Stores are ranked by the number of items to investigate. The table also gives each store's eligible assortment and flagged percentage. All ten stores are included, even when the flag count is zero. The dates and thresholds are explicit analytical choices.

## Data and verification

The M5 evaluation training file contains 30,490 item-store series with 1,941 daily sales columns. Python and DuckDB reshape the observations into 59,181,090 rows, join calendar dates and weekly selling prices, and write one date-sorted Parquet file per store. A left join preserves unpriced days for the full sales history. The facts span January 29, 2011, through May 22, 2016, and contain 66,927,173 units sold.

The repository includes derived results only. The downloader uses a pinned public mirror and verifies the archive's SHA-256. The transform uses the evaluation **training** split. An independent CSV pass checks the full row and unit totals, recomputes every store's numerator and denominator, and writes the item-level review queue. The chart above was rendered from these local results.

[Competition data](https://www.kaggle.com/competitions/m5-forecasting-accuracy/data) · [Pinned Nixtla archive](https://github.com/Nixtla/m5-forecasts/tree/72b8e7fd3b565b3c538adcb1d1a05117d8562d7e/datasets)

## Reproduce locally

Use Python 3.11 or newer. From the repository root, run:

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python pipeline.py
python verify.py
```

Outputs are in `data/curated/`. To use a previously downloaded pinned archive, pass `--archive /path/to/m5.zip` to the pipeline. Use a fresh `--data` directory for a new run.

## Deploy to AWS

The AWS path stages the raw CSVs in a private S3 bucket, downloads those objects into a temporary Python workspace, transforms them to Parquet, and registers the facts in the Glue Data Catalog. Athena runs the [store ranking query](sql/store_review.sql) and checks it against the local calculation. Only the ten Athena result rows feed the QuickSight dashboard. The dashboard template defines a ranked bar chart and a table with eligible items and percentages. Rendering a dashboard visual queries the small summary table.

1. Configure credentials for an AWS profile with permission to create these CloudFormation stacks and their resources. The scripts use `us-east-1` for billing metrics and project resources. In Billing preferences, enable **Receive CloudWatch billing alerts**. [AWS billing alarm setup](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/monitor_estimated_charges_with_cloudwatch.html)
2. Create the account-wide billing alarm and confirm the AWS Notifications subscription in the recipient's inbox. The example threshold is USD 1. Billing metrics update periodically. Charges can exceed the threshold before a notification arrives.

   ```sh
   python cloud.py --profile m5-retail alarm --email YOUR_EMAIL --threshold 1
   ```

3. Upload and transform the dataset, run the Athena queries and verify their results. The script prints the project's bucket name and saves query execution IDs and scanned bytes to `data/aws-run.json`. The workgroup limits each query to 100 MiB. A seven-day S3 lifecycle rule expires query result files.

   ```sh
   python cloud.py --profile m5-retail lake
   ```

4. Use an active QuickSight author account in the same region. Author enrollment can incur recurring charges. In QuickSight security and permissions, authorize Athena and the project bucket, including query result access. Publish the dashboard with the command below. It discovers a sole active author or accepts `--principal` with the intended QuickSight user ARN. Open the resulting URL as that user and check WI_2 against the ranking above. [AWS QuickSight access to Athena](https://docs.aws.amazon.com/quick/latest/userguide/athena.html)

   ```sh
   python cloud.py --profile m5-retail dashboard
   ```

## Project resources and cleanup

The billing, lake and dashboard templates are in [infra](infra). Each deploy command creates or updates its project stack. The data stack owns an encrypted S3 bucket, a Glue database with two external tables and a dedicated Athena workgroup. The dashboard stack owns the QuickSight data source, dataset and dashboard. Query IDs and account-specific settings stay outside the repository.

After the demonstration, delete the dashboard stack, empty the project bucket, and delete the lake stack to release those resources. Keep the billing alarm if desired. QuickSight account subscriptions are managed separately from the dashboard stack.
