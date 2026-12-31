# Databricks notebook source
# Scheduled daily DQ job. Also works as a final task in any existing pipeline job:
#   %pip install /Volumes/<catalog>/<schema>/libs/lakecheck-0.1.0-py3-none-any.whl

# COMMAND ----------
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "data_quality")
dbutils.widgets.text("pipeline", "")                 # empty = every enabled pipeline
dbutils.widgets.text("fail_on_severity", "")         # e.g. "critical" to fail the job on breaches
dbutils.widgets.text("pipelines_json", "")           # optional path to sync before running
dbutils.widgets.text("max_parallelism", "4")         # tables checked concurrently

# COMMAND ----------
from lakecheck import LakeCheck

lc = LakeCheck(spark, catalog=dbutils.widgets.get("catalog"), schema=dbutils.widgets.get("schema"))
lc.sync_rules()                                      # idempotent upsert of bundled rules JSON
if dbutils.widgets.get("pipelines_json"):
    lc.sync_pipelines(dbutils.widgets.get("pipelines_json"))

result = lc.run(pipeline=dbutils.widgets.get("pipeline") or None,
                max_parallelism=int(dbutils.widgets.get("max_parallelism")))
print(result.summary())

# COMMAND ----------
# Weighted scorecard (also persisted to lakecheck_scorecard for trending)
displayHTML(result.scorecard().to_html())

# COMMAND ----------
if dbutils.widgets.get("fail_on_severity"):
    result.raise_if(dbutils.widgets.get("fail_on_severity"))
