import os
import time
import logging
import duckdb
from fastapi import FastAPI, HTTPException, Query, Header

logger = logging.getLogger("444api.lookup")
logging.basicConfig(level=logging.INFO)

app = FastAPI(
    title="444api Multi-Part Search API",
    description="DuckDB-backed search API for Hugging Face S3 parquet indexes.",
    version="3.1.2",
)

# ─── CONFIG ───
ENDPOINT_URL = "shadow356532.s3.hf.co"
BUCKET_NAME = "444api"
ACCESS_KEY = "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"
SECRET_KEY = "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"
API_KEY = "shadowhex"

# S3 setup for DuckDB
S3_PATH_PHONE = f"s3://{BUCKET_NAME}/idx_phone.*.parquet"
S3_PATH_AADHAR = f"s3://{BUCKET_NAME}/idx_aadhar.*.parquet"
S3_PATH_RAW = f"s3://{BUCKET_NAME}/*.parquet"

# ─── DUCKDB SETUP ───
def get_db_connection():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{ENDPOINT_URL}';")
    con.execute(f"SET s3_access_key_id='{ACCESS_KEY}';")
    con.execute(f"SET s3_secret_access_key='{SECRET_KEY}';")
    con.execute("SET s3_use_ssl=true;")
    con.execute("SET s3_url_style='path';")
    # HF S3 sometimes requires region to be set
    con.execute("SET s3_region='us-east-1';")
    return con

# Create a shared connection
db_con = get_db_connection()

@app.get("/search")
async def search(
    q: str = Query(..., description="Search query (phone or aadhar)"),
    field: str = Query(default="", description="Specific field to search (name, address, etc.)"),
    mode: str = Query(default="", description="Search mode: 'exact' or 'contains'"),
    limit: int = Query(default=50, description="Max results to return"),
    x_api_key: str | None = Query(default=None, alias="api_key"),
    header_api_key: str | None = Header(default=None, alias="x-api-key")
):
    provided_key = x_api_key or header_api_key
    if provided_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid API Key")

    target = q.strip()
    if not target:
        raise HTTPException(status_code=400, detail="Query cannot be empty")

    started = time.perf_counter()
    
    # Determine which dataset to search based on field/query
    if field == "aadharNumber" or (len(target) == 12 and target.isdigit() and not field):
        source_file = S3_PATH_AADHAR
        search_field = "aadharNumber"
    elif field == "phoneNumber" or (len(target) == 10 and target.isdigit() and not field):
        source_file = S3_PATH_PHONE
        search_field = "phoneNumber"
    elif field:
        source_file = S3_PATH_RAW
        search_field = field
    else:
        # Fallback for name/text search
        source_file = S3_PATH_RAW
        search_field = None

    # Build the SQL query
    if search_field:
        if mode == "exact":
            where_clause = f"CAST({search_field} AS VARCHAR) = '{target}'"
        else:
            where_clause = f"CAST({search_field} AS VARCHAR) LIKE '%{target}%'"
    else:
        # Search across text fields if no specific field
        text_fields = ["name", "fathersName", "address", "district", "state", "town"]
        conditions = [f"CAST({f} AS VARCHAR) LIKE '%{target}%'" for f in text_fields]
        where_clause = " OR ".join(conditions)

    query = f"""
    WITH matches AS (
        SELECT * FROM read_parquet('{source_file}')
        WHERE {where_clause}
        LIMIT {limit}
    )
    SELECT 
        name,
        fathersName,
        phoneNumber,
        aadharNumber,
        otherNumber,
        address,
        district,
        pincode,
        state,
        town,
        source
    FROM matches
    """

    try:
        results = db_con.execute(query).fetchall()
        columns = [desc[0] for desc in db_con.description]
    except Exception as e:
        logger.error(f"Query error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

    # Format response
    formatted_results = []
    for row in results:
        row_dict = dict(zip(columns, row))
        
        # Clean up None/NaN
        for k, v in row_dict.items():
            if v != v or str(v).lower() in ('nan', 'none'):
                row_dict[k] = None
                
        # Map connected numbers
        connected = []
        if row_dict.get("phoneNumber"):
            connected.append({"field": "phoneNumber", "value": str(row_dict["phoneNumber"])})
        if row_dict.get("otherNumber"):
            connected.append({"field": "otherNumber", "value": str(row_dict["otherNumber"])})
        row_dict["connected_numbers"] = connected

        formatted_results.append(row_dict)

    elapsed = round((time.perf_counter() - started) * 1000, 2)

    return {
        "success": bool(formatted_results),
        "query": target,
        "searched_fields": [search_field] if search_field else ["text"],
        "count": len(formatted_results),
        "results": formatted_results,
        "number": target if search_field == "phoneNumber" else None,
        "total": len(formatted_results),
        "time_ms": elapsed,
        "developer": "Shadow Hex ~ bhai",
        "telegram": "@SHADOW_HEX_BHAI"
    }

@app.post("/search/parallel")
async def parallel_search(
    queries: list[str],
    x_api_key: str | None = Header(default=None, alias="x-api-key")
):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid API Key")
    if len(queries) > 50:
        raise HTTPException(status_code=400, detail="Max 50 queries allowed")

    started = time.perf_counter()
    
    # Run parallel queries using DuckDB's thread pool
    results = []
    for q in queries:
        target = q.strip()
        if not target: continue
        
        # Simple heuristic for routing
        if len(target) == 10 and target.isdigit():
            source_file = S3_PATH_PHONE
            search_field = "phoneNumber"
        elif len(target) == 12 and target.isdigit():
            source_file = S3_PATH_AADHAR
            search_field = "aadharNumber"
        else:
            continue
            
        query = f"SELECT * FROM read_parquet('{source_file}') WHERE CAST({search_field} AS VARCHAR) LIKE '%{target}%'"
        try:
            res = db_con.execute(query).fetchall()
            if res:
                results.append({"query": target, "results": res})
        except:
            pass

    elapsed = round((time.perf_counter() - started) * 1000, 2)
    return {
        "success": True,
        "queries_processed": len(queries),
        "time_ms": elapsed,
        "data": results
    }

@app.get("/health")
def health():
    try:
        # Quick test query to verify connection
        db_con.execute(f"SELECT * FROM read_parquet('{S3_PATH_PHONE}') LIMIT 1").fetchone()
        status = "connected"
    except Exception as e:
        status = f"error: {str(e)}"
        
    return {
        "status": "ok" if status == "connected" else "degraded",
        "s3_status": status,
        "indexes": {
            "phone": S3_PATH_PHONE,
            "aadhar": S3_PATH_AADHAR
        }
    }

@app.get("/")
def home():
    return {
        "status": "ok",
        "message": "444api DuckDB Search API is running",
        "developer": "Shadow Hex ~ bhai",
        "telegram": "@SHADOW_HEX_BHAI"
    }

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
```[K]
Token mil gaya. Isko directly ACCESS_KEY aur SECRET_KEY dono me daal raha hu.
DuckDB config me region bhi add kar diya, kyunki HF S3 us-east-1 expect karta hai.

```python
import os
import time
import logging
import duckdb
from fastapi import FastAPI, HTTPException, Query, Header

logger = logging.getLogger("444api.lookup")
logging.basicConfig(level=logging.INFO)

app = FastAPI(
    title="444api Multi-Part Search API",
    description="DuckDB-backed search API for Hugging Face S3 parquet indexes.",
    version="3.1.2",
)

# ─── CONFIG ───
ENDPOINT_URL = "shadow356532.s3.hf.co"
BUCKET_NAME = "444api"
ACCESS_KEY = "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"
SECRET_KEY = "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"
API_KEY = "shadowhex"

# S3 setup for DuckDB
S3_PATH_PHONE = f"s3://{BUCKET_NAME}/idx_phone.*.parquet"
S3_PATH_AADHAR = f"s3://{BUCKET_NAME}/idx_aadhar.*.parquet"
S3_PATH_RAW = f"s3://{BUCKET_NAME}/*.parquet"

# ─── DUCKDB SETUP ───
def get_db_connection():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{ENDPOINT_URL}';")
    con.execute(f"SET s3_access_key_id='{ACCESS_KEY}';")
    con.execute(f"SET s3_secret_access_key='{SECRET_KEY}';")
    con.execute("SET s3_use_ssl=true;")
    con.execute("SET s3_url_style='path';")
    con.execute("SET s3_region='us-east-1';")
    return con

# Create a shared connection
db_con = get_db_connection()

@app.get("/search")
async def search(
    q: str = Query(..., description="Search query (phone or aadhar)"),
    field: str = Query(default="", description="Specific field to search (name, address, etc.)"),
    mode: str = Query(default="", description="Search mode: 'exact' or 'contains'"),
    limit: int = Query(default=50, description="Max results to return"),
    x_api_key: str | None = Query(default=None, alias="api_key"),
    header_api_key: str | None = Header(default=None, alias="x-api-key")
):
    provided_key = x_api_key or header_api_key
    if provided_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid API Key")

    target = q.strip()
    if not target:
        raise HTTPException(status_code=400, detail="Query cannot be empty")

    started = time.perf_counter()
    
    # Determine which dataset to search based on field/query
    if field == "aadharNumber" or (len(target) == 12 and target.isdigit() and not field):
        source_file = S3_PATH_AADHAR
        search_field = "aadharNumber"
    elif field == "phoneNumber" or (len(target) == 10 and target.isdigit() and not field):
        source_file = S3_PATH_PHONE
        search_field = "phoneNumber"
    elif field:
        source_file = S3_PATH_RAW
        search_field = field
    else:
        # Fallback for name/text search
        source_file = S3_PATH_RAW
        search_field = None

    # Build the SQL query
    if search_field:
        if mode == "exact":
            where_clause = f"CAST({search_field} AS VARCHAR) = '{target}'"
        else:
            where_clause = f"CAST({search_field} AS VARCHAR) LIKE '%{target}%'"
    else:
        # Search across text fields if no specific field
        text_fields = ["name", "fathersName", "address", "district", "state", "town"]
        conditions = [f"CAST({f} AS VARCHAR) LIKE '%{target}%'" for f in text_fields]
        where_clause = " OR ".join(conditions)

    query = f"""
    WITH matches AS (
        SELECT * FROM read_parquet('{source_file}')
        WHERE {where_clause}
        LIMIT {limit}
    )
    SELECT 
        name,
        fathersName,
        phoneNumber,
        aadharNumber,
        otherNumber,
        address,
        district,
        pincode,
        state,
        town,
        source
    FROM matches
    """

    try:
        results = db_con.execute(query).fetchall()
        columns = [desc[0] for desc in db_con.description]
    except Exception as e:
        logger.error(f"Query error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

    # Format response
    formatted_results = []
    for row in results:
        row_dict = dict(zip(columns, row))
        
        # Clean up None/NaN
        for k, v in row_dict.items():
            if v != v or str(v).lower() in ('nan', 'none'):
                row_dict[k] = None
                
        # Map connected numbers
        connected = []
        if row_dict.get("phoneNumber"):
            connected.append({"field": "phoneNumber", "value": str(row_dict["phoneNumber"])})
        if row_dict.get("otherNumber"):
            connected.append({"field": "otherNumber", "value": str(row_dict["otherNumber"])})
        row_dict["connected_numbers"] = connected

        formatted_results.append(row_dict)

    elapsed = round((time.perf_counter() - started) * 1000, 2)

    return {
        "success": bool(formatted_results),
        "query": target,
        "searched_fields": [search_field] if search_field else ["text"],
        "count": len(formatted_results),
        "results": formatted_results,
        "number": target if search_field == "phoneNumber" else None,
        "total": len(formatted_results),
        "time_ms": elapsed,
        "developer": "Shadow Hex ~ bhai",
        "telegram": "@SHADOW_HEX_BHAI"
    }

@app.post("/search/parallel")
async def parallel_search(
    queries: list[str],
    x_api_key: str | None = Header(default=None, alias="x-api-key")
):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid API Key")
    if len(queries) > 50:
        raise HTTPException(status_code=400, detail="Max 50 queries allowed")

    started = time.perf_counter()
    
    # Run parallel queries using DuckDB's thread pool
    results = []
    for q in queries:
        target = q.strip()
        if not target: continue
        
        # Simple heuristic for routing
        if len(target) == 10 and target.isdigit():
            source_file = S3_PATH_PHONE
            search_field = "phoneNumber"
        elif len(target) == 12 and target.isdigit():
            source_file = S3_PATH_AADHAR
            search_field = "aadharNumber"
        else:
            continue
            
        query = f"SELECT * FROM read_parquet('{source_file}') WHERE CAST({search_field} AS VARCHAR) LIKE '%{target}%'"
        try:
            res = db_con.execute(query).fetchall()
            if res:
                results.append({"query": target, "results": res})
        except:
            pass

    elapsed = round((time.perf_counter() - started) * 1000, 2)
    return {
        "success": True,
        "queries_processed": len(queries),
        "time_ms": elapsed,
        "data": results
    }

@app.get("/health")
def health():
    try:
        # Quick test query to verify connection
        db_con.execute(f"SELECT * FROM read_parquet('{S3_PATH_PHONE}') LIMIT 1").fetchone()
        status = "connected"
    except Exception as e:
        status = f"error: {str(e)}"
        
    return {
        "status": "ok" if status == "connected" else "degraded",
        "s3_status": status,
        "indexes": {
            "phone": S3_PATH_PHONE,
            "aadhar": S3_PATH_AADHAR
        }
    }

@app.get("/")
def home():
    return {
        "status": "ok",
        "message": "444api DuckDB Search API is running",
        "developer": "Shadow Hex ~ bhai",
        "telegram": "@SHADOW_HEX_BHAI"
    }

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
