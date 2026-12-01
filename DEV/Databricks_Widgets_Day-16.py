# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC ### What is a widget?
# MAGIC A widget is an **input control** (text box, dropdown...) shown at the top of the notebook. Its value can be read in code and **overridden** by Azure Data Factory, Databricks Workflows or `dbutils.notebook.run`.
# MAGIC
# MAGIC | Widget type | Looks like | User can type? | Selection | Typical use |
# MAGIC |---|---|---|---|---|
# MAGIC | `text` | text box | yes | free text | date, file name, table name |
# MAGIC | `dropdown` | list | no | one of the choices | environment (dev/qa/prod) |
# MAGIC | `combobox` | text box + list | yes | choice **or** typed value | country, region |
# MAGIC | `multiselect` | checkbox list | no | many choices | list of tables to load |
# MAGIC
# MAGIC **Signatures**
# MAGIC ```python
# MAGIC dbutils.widgets.text(name, defaultValue, label)
# MAGIC dbutils.widgets.dropdown(name, defaultValue, choices, label)
# MAGIC dbutils.widgets.combobox(name, defaultValue, choices, label)
# MAGIC dbutils.widgets.multiselect(name, defaultValue, choices, label)
# MAGIC ```
# MAGIC `name` is the identifier used in code *and* the name ADF must pass; `label` is only the display text.

# COMMAND ----------

# Start clean using below once
dbutils.widgets.removeAll()
dbutils.widgets.help()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Text widget

# COMMAND ----------

# dbutils.widgets.text(name, defaultValue, label)
dbutils.widgets.text("student_name", "svrc", "Student Name_label")
name = dbutils.widgets.get("student_name")
print(f"Hello, {name}!")

# COMMAND ----------

# MAGIC %md
# MAGIC **Try it:** change the value in the widget box at the top and re-run the cell above. The code did not change — only the input did.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Dropdown widget

# COMMAND ----------

# dbutils.widgets.dropdown(name, defaultValue, choices, label)
dbutils.widgets.dropdown("env", "dev", ["dev", "qa", "prod"], "Environment")
env = dbutils.widgets.get("env")
print("Running in:", env)

# Typical real-world use: choose a storage account / database by environment
storage_by_env = {"dev": "stdevdatalake", "qa": "stqadatalake", "prod": "stproddatalake"}
print("Storage account:", storage_by_env[env])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Combobox widget

# COMMAND ----------

#dbutils.widgets.combobox(name, defaultValue, choices, label)


# COMMAND ----------

# dbutils.widgets.combobox(name, defaultValue, choices, label)
# NOTE: a combobox allows only ONE selection at a time (a single choice from the
# list, or one typed value). It does NOT support multiple selections.
# To pick several values at once, use dbutils.widgets.multiselect instead
# (see section 4 below) – its value comes back as a comma-separated string.

dbutils.widgets.combobox("country", "", ["India", "USA", "UK", "Germany"], "Country")
print(dbutils.widgets.get("country"))
# Try typing "Japan" in the box – a combobox accepts values that are not in the list

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Multiselect widget (value comes back as a comma-separated string)

# COMMAND ----------

#dbutils.widgets.multiselect(name, defaultValue, choices, label)

# COMMAND ----------

dbutils.widgets.multiselect("tables", "customers",
                            ["customers", "orders", "products", "payments"], "Tables to load")
raw = dbutils.widgets.get("tables")
print("Raw value :", repr(raw), type(raw))

tables = [t.strip() for t in raw.split(",") if t.strip()]
print("As list   :", tables)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Reading & managing widgets
# MAGIC | Command | Meaning |
# MAGIC |---|---|
# MAGIC | `dbutils.widgets.get("x")` | value of one widget (**string**) |
# MAGIC | `dbutils.widgets.getAll()` | all widgets as a dict (DBR 13.3 LTS+) |
# MAGIC | `dbutils.widgets.remove("x")` | delete one widget |
# MAGIC | `dbutils.widgets.removeAll()` | delete all widgets |
# MAGIC | `dbutils.widgets.getArgument("x", "fallback")` | get with a fallback if widget missing (older style) |

# COMMAND ----------

all_params = dbutils.widgets.getAll()
print(all_params)

# COMMAND ----------

# Reading a widget that does not exist raises an error – a classic student mistake
try:
    dbutils.widgets.get("test_env")
    print("env exists")
    #dbutils.widgets.get("does_not_exist")
except Exception as e:
    print("Error ->", str(e)[:150])

# COMMAND ----------

# Remove just one widget
dbutils.widgets.remove("country")
print(list(dbutils.widgets.getAll().keys()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Widget values are ALWAYS strings
# MAGIC This is the **#1 source of bugs**. Cast explicitly.

# COMMAND ----------

dbutils.widgets.text("num_rows", "5", "Number of rows")
dbutils.widgets.text("load_date", "2026-11-29", "Load Date (yyyy-MM-dd)")
dbutils.widgets.dropdown("full_load", "false", ["true", "false"], "Full load?")

num_rows  = int(dbutils.widgets.get("num_rows"))
full_load = dbutils.widgets.get("full_load").lower() == "true"   # string -> bool

from datetime import datetime
load_date = datetime.strptime(dbutils.widgets.get("load_date"), "%Y-%m-%d").date()

print(type(num_rows), type(full_load), type(load_date))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Using widgets with Spark
# MAGIC Create sample sales data, then filter it with widget values.

# COMMAND ----------

from pyspark.sql import functions as F

data = [
    (1, "India",   "Laptop",   55000, "2026-11-27"),
    (2, "USA",     "Phone",    42000, "2026-11-28"),
    (3, "India",   "Tablet",   30000, "2026-11-29"),
    (4, "UK",      "Laptop",   60000, "2026-11-29"),
    (5, "Germany", "Monitor",  15000, "2026-11-29"),
    (6, "India",   "Phone",    38000, "2026-11-29"),
]
sales = spark.createDataFrame(data, ["order_id", "country", "product", "amount", "order_date"])
sales.createOrReplaceTempView("sales")
display(sales)

# COMMAND ----------

dbutils.widgets.combobox("country", "India", ["India", "USA", "UK", "Germany"], "Country")
dbutils.widgets.text("min_amount", "35000", "Minimum amount")

country    = dbutils.widgets.get("country")
min_amount = int(dbutils.widgets.get("min_amount"))

display(sales.filter((F.col("country") == country) & (F.col("amount") >= min_amount)))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Using widgets inside SQL
# MAGIC **Option A – safest (recommended): parameter markers with `spark.sql(..., args={...})`** (Spark 3.4+)  
# MAGIC This prevents SQL injection because values are bound, not pasted into the text.

# COMMAND ----------

df = spark.sql(
    "SELECT * FROM sales WHERE country = :c AND amount >= :m",
    args={"c": country, "m": min_amount}
)
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC **Option B – f-string** (simple, fine for trusted internal values like table names, *not* for free user input):

# COMMAND ----------

display(spark.sql(f"SELECT * FROM sales WHERE country = '{country}' AND order_date = '2026-11-29'"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Option C – directly in a `%sql` cell** (newer runtimes, DBR 15.2+, support `:widget_name` markers).  
# MAGIC If your cluster is older, skip this one.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM sales WHERE country = :country

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Best practice: a small helper to read parameters safely
# MAGIC Gives a default, type-casting and clear errors — and works whether the notebook runs **interactively, from ADF, or from a Job**.

# COMMAND ----------

def get_param(name, default=None, cast=str, required=False):
    """Read a widget safely. Creates it (text) with the default if it does not exist."""
    try:
        value = dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, "" if default is None else str(default), name)
        value = dbutils.widgets.get(name)
    if value == "" and default is not None:
        value = default
    if required and (value is None or value == ""):
        raise ValueError(f"Required parameter '{name}' is missing")
    return cast(value)

rows = get_param("num_rows", 10, int)
dt   = get_param("load_date", "2026-11-29")
print(rows, dt)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Where do widget values come from at run time?
# MAGIC | How the notebook is started | Where values come from |
# MAGIC |---|---|
# MAGIC | Interactive (you click Run) | what is in the widget bar (or the defaults) |
# MAGIC | `dbutils.notebook.run(path, timeout, {"env":"prod"})` | the arguments dict overrides the defaults |
# MAGIC | **ADF Notebook activity** → *Base parameters* | names must match the widget names exactly |
# MAGIC | **Databricks Workflows (Jobs)** → task *Parameters* | same — name = widget name |
# MAGIC
# MAGIC **Important behaviour:** the code must create the widget (`dbutils.widgets.text(...)`) for parameters passed by ADF/Jobs to be picked up — passing a parameter for a widget that was never defined has no effect.
# MAGIC
# MAGIC ## 10. Common mistakes
# MAGIC 1. Forgetting that `get` returns a **string** (`"5" + 1` fails).
# MAGIC 2. Reading a widget before creating it.
# MAGIC 3. Different **name** in ADF and in the notebook (case-sensitive).
# MAGIC 4. Multiselect → treating the result as a list instead of `"a,b,c"`.
# MAGIC 5. Leaving a widget definition with an old default after changing code → run `removeAll()` first when developing.
# MAGIC
# MAGIC ## Exercises (answers in notebook 06)
# MAGIC 1. Create a `dropdown` called `file_format` with `csv`, `json`, `parquet` and print the selection.
# MAGIC 2. Create a `multiselect` called `columns` and select only those columns from the `sales` DataFrame.
# MAGIC 3. Add a `text` widget `top_n`; display the top-N orders by amount.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Practice Exercises (with solutions)
# MAGIC
# MAGIC
# MAGIC 1. Create a `dropdown` called `file_format` with `csv`, `json`, `parquet` and print the selection.
# MAGIC 2. Create a `multiselect` called `columns` and select only those columns from the `sales` DataFrame.
# MAGIC 3. Add a `text` widget `top_n`; display the top-N orders by amount.
# MAGIC 4. Create a `dropdown` `full_load` (true/false) and print `"Full load"` or `"Incremental load"` accordingly.

# COMMAND ----------

# SOLUTION 1
dbutils.widgets.dropdown("file_format", "csv", ["csv", "json", "parquet"], "File format")
print("Selected:", dbutils.widgets.get("file_format"))

# COMMAND ----------

# SOLUTION 2
dbutils.widgets.multiselect("columns", "order_id,amount", sales.columns, "Columns")
chosen = [c for c in dbutils.widgets.get("columns").split(",") if c]
display(sales.select(*chosen))

# COMMAND ----------

# SOLUTION 3
dbutils.widgets.text("top_n", "3", "Top N")
n = int(dbutils.widgets.get("top_n"))
display(sales.orderBy(F.col("amount").desc()).limit(n))

# COMMAND ----------

# SOLUTION 4  (note: "full_load" widget already exists from section 6, so we only read it)
print("Full load" if dbutils.widgets.get("full_load").lower() == "true" else "Incremental load")

# COMMAND ----------

# Clean up
dbutils.widgets.removeAll()