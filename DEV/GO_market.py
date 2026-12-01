# Databricks notebook source
# MAGIC %run ../utils/DefineFunction

# COMMAND ----------

# Get the Widgets from ADF-Notebook Parameters
dbutils.widgets.text("RL_Database","")
dbutils.widgets.text("RL_Container","")
dbutils.widgets.text("SourceName","")
dbutils.widgets.text("PipelineName","")
dbutils.widgets.text("NotebookPath","")

# COMMAND ----------

# Create Variable to assign the Widgets Values
RL_Database = dbutils.widgets.get("RL_Database")
RL_Container = dbutils.widgets.get("RL_Container")
SourceName = dbutils.widgets.get("SourceName")
PipelineName = dbutils.widgets.get("PipelineName")
NotebookPath = dbutils.widgets.get("NotebookPath")

# COMMAND ----------

import configparser
config = configparser.ConfigParser()
config.read('/Workspace/Shared/Env/init.ini')



RL_Storage = config.get('EnvironmentVariable', 'RefStorage')
Environment = config.get('EnvironmentVariable', 'Environment')
DatabaseEnvName = config.get('EnvironmentVariable', 'DatabaseEnvName')
print("Refinement Storage : " + RL_Storage)
print("Environment : " + Environment)
print("DatabaseEnvName : " + DatabaseEnvName)

# COMMAND ----------

from datetime import date 
import pytz
from pyspark.sql import Row

# Region definition
Region = RL_Database.split("_")[2]

# Filter table according to LoadType, Flag and batch_Number
Sorted_table = spark.read.csv("/mnt/" + RL_Storage + "/silver-go-mapis/GO_MAPIS_Configuration_Table.csv", header="true", inferSchema="true")
Sorted_table = Sorted_table.filter((col("ActiveFlag") == 'true') & (col("BatchName") == 'Batch_1'))
display(Sorted_table)

Failed_TableList={}

for row in Sorted_table.rdd.collect():
  try:
    print(row.TableName)
    # start time of data loading.
    StartTime = datetime.utcnow().astimezone(pytz.timezone('Asia/Singapore'))  

    market_view = f"select * from {DatabaseEnvName}go_mapis.{row.TableName}"
    df_marketview = spark.sql(market_view)
    df_firstrow = df_marketview.take(1)

    if len(df_firstrow) > 0 : #if no.of records>1 then write data in delta table
      df_marketview.write \
      .format("delta") \
      .mode("overwrite") \
      .option("overwriteSchema", "true") \
      .option("path","/mnt/" + RL_Storage + "/" + RL_Container + "/" + SourceName + "/" + row.TableName) \
      .saveAsTable(RL_Database + "." + row.TableName)

      # End time of data loading.
      # Convert the UTC datetime to SGT timezone
      EndTime = datetime.utcnow().astimezone(pytz.timezone('Asia/Singapore'))

      # Log the audit data by calling the log_audit_success function.
      log_audit_success(RL_Regional_Database=RL_Database, TableName=row.TableName, SourceName="GO", PipelineName=PipelineName,  NotebookPath=NotebookPath, Type="FullLoad", Status="SUCCEEDED", StartTime=StartTime, EndTime=EndTime,  ErrorDescription=None, Region=Region, FileName=None, FileSize=None)
    else:
      print("data doesnt exists")

    # Vacuum the delta table weekly once
    today = datetime.utcnow().astimezone(pytz.timezone('Asia/Singapore'))
    if today.weekday() == 6 and len(df_firstrow) > 0:
        spark.sql(f"VACUUM {RL_Database}.{row.TableName}")
        print('Vacuum command completed')

  except Exception as e:
    msg = f"An error occurred in {RL_Database}: {e}"
    msg=msg.replace("'","")
    print(msg)

    # To append error message with tablename
    Failed_TableList[row.TableName] = str(msg)

    # To record the log timestamp
    TimeStamp= datetime.utcnow()
    TimeStamp = TimeStamp.strftime('%Y-%m-%d %H:%M:%S')

    # Log the audit data by calling the log_audit_failure function.
    log_audit_failure(RL_Regional_Database=RL_Database, TableName=row.TableName, SourceName="GO", PipelineName=PipelineName,  NotebookPath=NotebookPath, Type="FullLoad", Status="FAILED",EndTime=TimeStamp, ErrorDescription=msg, Region=Region,  FileName=None, FileSize=None)

    # To ensure that the pipeline continue with next tables.
    pass

if(len(Failed_TableList)) > 0:
  Failed_List= list(map(list, Failed_TableList.items()))
  Failed_DF = spark.createDataFrame(Failed_List, ["TableName", "ErrorMeassage"])
  display(Failed_DF)
  #Calling emailfailurealert function to send the email alert on data loading failure
  failurealert(DatabaseName=RL_Database, SourceName="GO", PipelineName=PipelineName, NotebookPath=NotebookPath, RefStorage=RL_Storage, msg=Failed_DF, Environment=Environment)
  assert False