# Databricks notebook source
# MAGIC %md
# MAGIC ### `dbutils` 
# MAGIC
# MAGIC
# MAGIC `dbutils` is a built-in utility object available in every Databricks notebook and job (no import needed).
# MAGIC
# MAGIC | Module | Purpose | Covered in |
# MAGIC |---|---|---|
# MAGIC | `dbutils.fs` | File-system operations (DBFS, Volumes, ADLS Gen2) | Part 1 |
# MAGIC | `dbutils.notebook` | Run other notebooks, return values | Part 2 |
# MAGIC | `dbutils.secrets` | Read secrets (Azure Key Vault) safely | Part 3 |
# MAGIC | `dbutils.jobs` | Pass values between Workflow tasks | Part 3 |
# MAGIC | `dbutils.data`, `dbutils.library`, `dbutils.credentials` | Profiling, library restart, credentials | Part 3 |
# MAGIC | `dbutils.widgets` | Notebook parameters | Notebook 1 |
# MAGIC
# MAGIC Run the cells top to bottom. This is a **single-file** notebook: Part 2 demonstrates `dbutils.notebook.run` by letting the notebook call *itself* in "child mode" (see the explanation there).

# COMMAND ----------

dbutils.help()

# COMMAND ----------

# ---- Common setup + "child mode" guard (used by Part 2) ----
# If your workspace has public DBFS disabled, use a Unity Catalog Volume path instead:
#   /Volumes/<catalog>/<schema>/<volume>/dbutils_demo
import json, time
dbutils.widgets.text("base_path", "dbfs:/tmp/dbutils_demo", "Base Path")
dbutils.widgets.text("run_mode", "main", "Run mode (main/child)")
dbutils.widgets.text("entity", "customers", "Entity (child mode)")
dbutils.widgets.text("rows", "5", "Rows (child mode)")
dbutils.widgets.text("load_date", "2026-11-29", "Load date (child mode)")

BASE = dbutils.widgets.get("base_path").rstrip("/")

if dbutils.widgets.get("run_mode") == "child":
    # --- This block only runs when the notebook is called by dbutils.notebook.run in Part 2 ---
    entity, rows = dbutils.widgets.get("entity"), int(dbutils.widgets.get("rows"))
    if entity == "bad_entity":
        raise ValueError("Simulated failure: unknown entity 'bad_entity'")
    count = spark.range(rows).count()
    dbutils.notebook.exit(json.dumps({"status": "SUCCESS", "entity": entity,
                                      "load_date": dbutils.widgets.get("load_date"),
                                      "rows_processed": count}))

print("Main mode. Working folder:", BASE)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Part 1 — `dbutils.fs` : File System Utilities
# MAGIC Work with **DBFS**, **Unity Catalog Volumes** and **ADLS Gen2** using one API.
# MAGIC
# MAGIC ### Storage paths you will meet
# MAGIC | Path style | Where it points | Notes |
# MAGIC |---|---|---|
# MAGIC | `dbfs:/tmp/...` or `/tmp/...` | DBFS root | may be disabled in new secure workspaces |
# MAGIC | `/Volumes/<cat>/<schema>/<vol>/...` | Unity Catalog Volumes | **recommended** for governed files |
# MAGIC | `abfss://<container>@<account>.dfs.core.windows.net/path` | ADLS Gen2 | the production data lake |
# MAGIC | `file:/tmp/...` | driver local disk | temporary, lost when cluster stops |
# MAGIC
# MAGIC ## Command summary
# MAGIC | Command | Purpose |
# MAGIC |---|---|
# MAGIC | `ls(path)` | list files/folders |
# MAGIC | `mkdirs(path)` | create folder (and parents) |
# MAGIC | `put(path, text, overwrite)` | write a small text file |
# MAGIC | `head(path, maxBytes)` | preview file start |
# MAGIC | `cp(src, dst, recurse)` | copy |
# MAGIC | `mv(src, dst, recurse)` | move/rename |
# MAGIC | `rm(path, recurse)` | delete |
# MAGIC | `mounts()` / `mount()` | legacy mount points (avoid for new projects) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. mkdirs + put + ls

# COMMAND ----------

# pharma_catalog.bronze.pharma_b4_volume_test1

# COMMAND ----------

# DBTITLE 1,1. mkdirs + put + ls (fixed)
# BASE may hold a dotted catalog.schema.volume name — expand it to a /Volumes
# scratch path (public DBFS root is disabled in this workspace; keep the demo
# out of the volume's landing folders)
if not BASE.startswith(("/", "dbfs:", "file:")):
    BASE = "/Volumes/" + "/".join(BASE.split(".")) + "/dbutils_demo"
print(BASE)
dbutils.fs.rm(BASE, True)                       # start clean (recursive delete)
dbutils.fs.mkdirs(f"{BASE}/test_utils_1")
dbutils.fs.mkdirs(f"{BASE}/test_utils_2")

dbutils.fs.put(f"{BASE}/test_utils_1/hello.txt", "Hello Databricks!\nThis is line 2.\n", True)
print(dbutils.fs.ls('/Volumes/pharma_catalog/bronze/pharma_b4_volume_test1/dbutils_demo/test_utils_1/'))
# for f in dbutils.fs.ls(f"{BASE}"):
#     print(f.name, "|", f.size, "|", f.path)

# COMMAND ----------

# MAGIC %md
# MAGIC `dbutils.fs.ls` returns **FileInfo** objects with `path`, `name`, `size`, `modificationTime`. Folders end with `/`.

# COMMAND ----------

files = dbutils.fs.ls(f"{BASE}/test_utils_1")
df = spark.createDataFrame([(f.name, f.size, f.path, f.modificationTime) for f in files],
                           ["name", "size_bytes", "path", "modified_ms"])
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. head — preview a file without loading it

# COMMAND ----------

print(dbutils.fs.head(f"{BASE}/test_utils_1/hello.txt", 10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Write real data, then inspect the output folder

# COMMAND ----------

sales = spark.createDataFrame(
    [(1, "Laptop", 55000), (2, "Phone", 42000), (3, "Tablet", 30000)],
    ["order_id", "product", "amount"])

sales.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{BASE}/test_utils_1/sales_csv")
sales.write.mode("overwrite").parquet(f"{BASE}/test_utils_1/sales_parquet")

display(dbutils.fs.ls(f"{BASE}/test_utils_1/sales_csv"))

# COMMAND ----------

# MAGIC %md
# MAGIC Notice the extra files **`_SUCCESS`** and **`_committed_...`** and a part file with a **random name** (`part-00000-...csv`). Spark writes a *folder*, not a single file. Next: give the file a clean name.

# COMMAND ----------

# Rename the single part file to a friendly name (common real-world task)
part = [f.path for f in dbutils.fs.ls(f"{BASE}/test_utils_1/sales_csv") if f.name.startswith("part-")][0]
print(part)
dbutils.fs.cp(part, f"{BASE}/test_utils_1/sales_clean.csv")
print(dbutils.fs.head(f"{BASE}/test_utils_1/sales_clean.csv"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. cp, mv, rm

# COMMAND ----------



# COMMAND ----------

print(BASE)

# COMMAND ----------


# move (= copy + delete source) / rename
dbutils.fs.mv(f"{BASE}/test_utils_2/hello_copy.txt", f"{BASE}/test_utils_1/hello_renamed.txt")

# COMMAND ----------

# DBTITLE 1,4. cp, mv
# copy a file
dbutils.fs.cp(f"{BASE}/test_utils_1/hello.txt", f"{BASE}/test_utils_2/hello_copy.txt")

# move (= copy + delete source) / rename
dbutils.fs.mv(f"{BASE}/test_utils_2/hello_copy.txt", f"{BASE}/test_utils_1/hello_renamed.txt")

# copy a whole folder (recurse=True)
dbutils.fs.cp(f"{BASE}/test_utils_1/sales_parquet", f"{BASE}/test_utils_2/sales_parquet", True)

display(dbutils.fs.ls(f"{BASE}/test_utils_2"))

# COMMAND ----------

# delete a file, then a folder (recurse=True is REQUIRED for folders)
dbutils.fs.rm(f"{BASE}/test_utils_2/hello_renamed.txt")
dbutils.fs.rm(f"{BASE}/test_utils_2/sales_parquet", True)
display(dbutils.fs.ls(f"{BASE}/test_utils_2"))

# COMMAND ----------

# MAGIC %md
# MAGIC > ⚠️ **Warning:** `rm(path, True)` is permanent — there is no recycle bin. Always `ls` first.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Recursive listing & folder size (utility functions)

# COMMAND ----------

def list_files(path):
    """Yield every file under path (dbutils.fs.ls is NOT recursive)."""
    for f in dbutils.fs.ls(path):
        if f.isDir():
            yield from list_files(f.path)
        else:
            yield f

all_files = list(list_files(BASE))
total = sum(f.size for f in all_files)
print(f"{len(all_files)} files, {total/1024:.2f} KB total")
for f in all_files:
    print(f.path.replace(BASE, "…"), f.size)

# COMMAND ----------

# Check existence safely
def path_exists(path):
    try:
        dbutils.fs.ls(path)
        return True
    except Exception:
        return False

print(path_exists(f"{BASE}/test_utils_1"), path_exists(f"{BASE}/nope"))

# COMMAND ----------

# --- DO NOT RUN without real values. Shown for teaching. ---
# storage_account = "mystorageacct"
# container       = "raw"
#
# spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "OAuth")
# spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net",
#                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
# spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net",
#                dbutils.secrets.get("kv-scope", "sp-client-id"))
# spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net",
#                dbutils.secrets.get("kv-scope", "sp-client-secret"))
# spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net",
#                f"https://login.microsoftonline.com/{dbutils.secrets.get('kv-scope','tenant-id')}/oauth2/token")
#
# path = f"abfss://{container}@{storage_account}.dfs.core.windows.net/sales/2026/11/"
# display(dbutils.fs.ls(path))
# df = spark.read.option("header", True).csv(path)

# COMMAND ----------

# --- Legacy mount example (for understanding existing projects) ---
# dbutils.fs.mount(
#     source="abfss://raw@mystorageacct.dfs.core.windows.net/",
#     mount_point="/mnt/raw",
#     extra_configs=configs)      # configs = OAuth settings dict
# display(dbutils.fs.mounts())
# dbutils.fs.unmount("/mnt/raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ### Part 2 — `dbutils.notebook` : Orchestrating Notebooks
# MAGIC
# MAGIC ### Two ways to call another notebook
# MAGIC | | `%run ./child` | `dbutils.notebook.run("./child", timeout, args)` |
# MAGIC |---|---|---|
# MAGIC | How it works | **Inlines** the child into the current session | Starts a **separate run** (like an ephemeral job) |
# MAGIC | Variables/functions shared? | **Yes** | **No** — isolated |
# MAGIC | Parameters | limited | **arguments dict → child widgets** |
# MAGIC | Return value | none | **string** via `dbutils.notebook.exit()` |
# MAGIC | Timeout / retry | no | **yes** |
# MAGIC | Parallel | no | **yes** (with threads) |
# MAGIC | Typical use | shared helper functions / config | pipeline steps, loops, orchestration |
# MAGIC
# MAGIC ```python
# MAGIC result = dbutils.notebook.run(path, timeout_seconds, arguments_dict)   # parent
# MAGIC dbutils.notebook.exit(value_as_string)                                  # child
# MAGIC ```
# MAGIC
# MAGIC ### How this single-file demo works
# MAGIC In real projects the child is a **separate notebook**. To keep this material in one file, the parent calls **this same notebook** with `run_mode = child`. The guard cell near the top detects child mode, does the work and calls `dbutils.notebook.exit(...)`. To use a separate child notebook, just replace `NOTEBOOK_PATH` with the child's path.

# COMMAND ----------

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
NOTEBOOK_PATH = ctx.notebookPath().get()
print("This notebook:", NOTEBOOK_PATH)

result = dbutils.notebook.run(NOTEBOOK_PATH, 300,
                              {"run_mode": "child", "entity": "orders", "rows": "10", "load_date": "2026-11-29"})
print("Raw string returned :", result)
print("Parsed rows_processed:", json.loads(result)["rows_processed"])

# COMMAND ----------

# MAGIC %md
# MAGIC > Click the **“Notebook job #...”** link in the output to show students that the child ran as a **separate run**.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Loop over many entities (mini orchestrator)

# COMMAND ----------

results = []
for e in ["customers", "orders", "products", "payments"]:
    r = json.loads(dbutils.notebook.run(NOTEBOOK_PATH, 300,
                   {"run_mode": "child", "entity": e, "rows": "8", "load_date": "2026-11-29"}))
    results.append(r)
display(spark.createDataFrame(results))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Run notebooks in parallel (threads)

# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor

def run_one(entity):
    return run_with_retry(NOTEBOOK_PATH, 300,
                          {"run_mode": "child", "entity": entity, "rows": "5"}, max_retries=0)

with ThreadPoolExecutor(max_workers=3) as pool:
    par = list(pool.map(run_one, ["customers", "orders", "products", "bad_entity"]))

display(spark.createDataFrame([(r.get("entity"), r.get("status"), r.get("rows_processed")) for r in par],
                              "entity string, status string, rows_processed long"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### `%run` for shared helpers
# MAGIC `%run` must be the **only content of its cell**, e.g. `%run ./common_functions`. Afterwards, all functions/variables defined there are available.
# MAGIC
# MAGIC ### Returning data
# MAGIC `exit()` returns only a **small string**. For big results, write to a Delta table/file and return the **path** in JSON.
# MAGIC
# MAGIC ### Azure Data Factory integration
# MAGIC 1. ADF pipeline → **Databricks → Notebook** activity (linked service = workspace URL + auth + cluster).
# MAGIC 2. *Settings* → Notebook path, e.g. `/Workspace/Users/you@company.com/my_notebook`.
# MAGIC 3. *Base parameters*: name = **widget name**, value = expression, e.g. `@pipeline().parameters.load_date`.
# MAGIC 4. Read the notebook's exit value in the next activity: `@activity('Run Notebook').output.runOutput`  
# MAGIC    (JSON field: `@json(activity('Run Notebook').output.runOutput).rows_processed`).

# COMMAND ----------

# MAGIC %md
# MAGIC ### Part C — Other handy utilities
# MAGIC ### Notebook context (who/where am I running?)

# COMMAND ----------

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
print("Notebook path:", ctx.notebookPath().get())
print("User         :", ctx.userName().get())

# COMMAND ----------

# MAGIC %md
# MAGIC ### `dbutils.data.summarize` — instant data profile

# COMMAND ----------

df = spark.createDataFrame(
    [(1, "India", 55000.0), (2, "USA", 42000.0), (3, "UK", None), (4, "India", 30000.0)],
    ["id", "country", "amount"])
dbutils.data.summarize(df)

# COMMAND ----------

dbutils.jobs.help()
dbutils.secrets.help()

# COMMAND ----------

Print('The notebook is completed')