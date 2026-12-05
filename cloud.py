"""Deploy the billing alarm, data lake, and QuickSight dashboard in sequence."""
import argparse
import csv
import io
import json
import tempfile
import time
from decimal import Decimal
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from pipeline import EXPECTED_ROWS, MEMBERS, ROOT, prepare, transform

REGION = "us-east-1"
ALARM = "m5-retail-billing"
LAKE = "m5-retail-lake"
DASHBOARD = "m5-retail-dashboard"


def stack_outputs(cf, name):
    stack = cf.describe_stacks(StackName=name)["Stacks"][0]
    return {item["OutputKey"]: item["OutputValue"] for item in stack["Outputs"]}


def deploy_stack(cf, name, template, **params):
    request = dict(StackName=name, TemplateBody=(ROOT / "infra" / template).read_text(),
                   Parameters=[dict(ParameterKey=k, ParameterValue=str(v)) for k, v in params.items()])
    try:
        cf.create_stack(**request)
        operation = "create"
    except cf.exceptions.AlreadyExistsException:
        try:
            cf.update_stack(**request)
        except ClientError as error:
            if "No updates are to be performed" in error.response["Error"]["Message"]:
                return stack_outputs(cf, name)
            raise
        operation = "update"
    print(f"Waiting for {name}...", flush=True)
    cf.get_waiter(f"stack_{operation}_complete").wait(StackName=name, WaiterConfig={"Delay": 5, "MaxAttempts": 180})
    return stack_outputs(cf, name)


def check_alarm(session, cf):
    alarm = stack_outputs(cf, ALARM)
    sns = session.client("sns")
    pages = sns.get_paginator("list_subscriptions_by_topic").paginate(TopicArn=alarm["Topic"])
    confirmed = any(s["Protocol"] == "email" and s["SubscriptionArn"].startswith("arn:")
                    for page in pages for s in page["Subscriptions"])
    state = session.client("cloudwatch").describe_alarms(AlarmNames=[alarm["Alarm"]])["MetricAlarms"][0]
    if not confirmed or not state["ActionsEnabled"] or alarm["Topic"] not in state["AlarmActions"]:
        raise SystemExit("Confirm the SNS email subscription and enable the billing alarm before deploying.")
    if state['StateValue'] == 'ALARM':
        print("CloudWatch reports that estimated account charges have crossed the alert threshold.", flush=True)


def query(athena, lake, sql):
    job = athena.start_query_execution(QueryString=sql, WorkGroup=lake["Workgroup"],
                                       QueryExecutionContext={"Database": lake["Database"]})["QueryExecutionId"]
    while True:
        execution = athena.get_query_execution(QueryExecutionId=job)["QueryExecution"]
        status = execution["Status"]
        if status["State"] == "SUCCEEDED":
            break
        if status["State"] in {"FAILED", "CANCELLED"}:
            raise RuntimeError(f"Athena {job}: {status.get('StateChangeReason', status['State'])}")
        time.sleep(1)
    result = athena.get_query_results(QueryExecutionId=job)["ResultSet"]["Rows"]
    rows = [[cell.get("VarCharValue") for cell in row["Data"]] for row in result]
    return rows, {"query_id": job, "bytes_scanned": execution["Statistics"]["DataScannedInBytes"]}


def normalize(rows):
    return sorted((r[0], int(r[1]), int(r[2]), Decimal(r[3])) for r in rows)


def load_lake(session, cf, data, archive):
    prepare(data, archive)
    lake = deploy_stack(cf, LAKE, "lake.yml")
    s3 = session.client("s3")
    bucket = lake["Bucket"]
    for name in MEMBERS:
        s3.upload_file(str(data / "raw" / name), bucket, "raw/" + name)
    with tempfile.TemporaryDirectory(dir=data) as directory:
        stage = Path(directory)
        raw = stage / "raw"
        curated = stage / "curated"
        raw.mkdir()
        curated.mkdir()
        for name in MEMBERS:
            s3.download_file(bucket, "raw/" + name, str(raw / name))
        transform(stage, curated)
        for file in sorted((curated / "daily").glob("*.parquet")):
            s3.upload_file(str(file), bucket, "curated/daily/" + file.name)
        audit = json.loads((curated / "audit.json").read_text())
        athena = session.client("athena")
        counts, quality = query(athena, lake, "SELECT count(*) AS fact_rows, sum(units) AS units_sold FROM daily_sales")
        if list(map(int, counts[1])) != [EXPECTED_ROWS, audit["units_sold"]]:
            raise RuntimeError("Athena totals differ from the local Parquet audit")
        rows, analysis = query(athena, lake, (ROOT / "sql/store_review.sql").read_text())
        with (curated / "store_review.csv").open(newline="") as f:
            expected = list(csv.reader(f))
        if rows[0] != expected[0] or normalize(rows[1:]) != normalize(expected[1:]):
            raise RuntimeError("Athena store summary differs from local results")
        out = io.StringIO()
        csv.writer(out, lineterminator="\n").writerows(rows)
        s3.put_object(Bucket=bucket, Key="mart/store_review.csv", Body=out.getvalue().encode(), ContentType="text/csv")
        visible, mart = query(athena, lake, "SELECT store_id, eligible_items, flagged_items, flagged_pct FROM store_review")
        if normalize(visible[1:]) != normalize(rows[1:]):
            raise RuntimeError("Dashboard table verification failed")
    receipt = dict(bucket=bucket, fact_audit=quality, store_review=analysis, dashboard_table=mart)
    (data / "aws-run.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print("Verified Athena results. Give QuickSight access to Athena and this project's bucket:", bucket)


def publish(session, cf, principal):
    lake = stack_outputs(cf, LAKE)
    aws_id = session.client("sts").get_caller_identity()["Account"]
    qs = session.client("quicksight")
    if not principal:
        users = [user for page in qs.get_paginator("list_users").paginate(AwsAccountId=aws_id, Namespace="default")
                 for user in page["UserList"] if user["Active"] and user["Role"] in ("ADMIN", "AUTHOR", "ADMIN_PRO", "AUTHOR_PRO")]
        if len(users) != 1:
            raise SystemExit("Supply --principal with the intended QuickSight author ARN.")
        principal = users[0]["Arn"]
    rows, _ = query(session.client("athena"), lake, "SELECT count(*) FROM store_review")
    if rows[1] != ["10"]:
        raise RuntimeError("Expected all ten stores before publishing the dashboard")
    outputs = deploy_stack(cf, DASHBOARD, "dashboard.yml", Principal=principal,
                           Database=lake["Database"], Workgroup=lake["Workgroup"])
    version = qs.describe_dashboard(AwsAccountId=aws_id, DashboardId="m5-retail-demand")["Dashboard"]["Version"]
    if version["Status"] not in {"CREATION_SUCCESSFUL", "UPDATE_SUCCESSFUL"}:
        raise RuntimeError(f"Dashboard version status: {version['Status']}")
    print(outputs["DashboardUrl"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", help="Named AWS profile. Defaults to the standard credential chain.")
    sub = parser.add_subparsers(dest="action", required=True)
    alarm = sub.add_parser("alarm")
    alarm.add_argument("--email", required=True)
    alarm.add_argument("--threshold", type=float, required=True)
    lake = sub.add_parser("lake")
    lake.add_argument("--data", type=Path, default=Path("data"))
    lake.add_argument("--archive", type=Path)
    dash = sub.add_parser("dashboard")
    dash.add_argument("--principal", help="QuickSight user ARN. Auto-detected for a single author.")
    args = parser.parse_args()
    session = boto3.Session(profile_name=args.profile, region_name=REGION)
    cf = session.client("cloudformation")
    if args.action == "alarm":
        outputs = deploy_stack(cf, ALARM, "alarm.yml", AlertEmail=args.email, ThresholdUSD=args.threshold)
        print("Billing alarm:", outputs["Alarm"], "\nConfirm the AWS Notifications email subscription.")
    else:
        check_alarm(session, cf)
        if args.action == "lake":
            load_lake(session, cf, args.data, args.archive)
        else:
            publish(session, cf, args.principal)
