import os
import re
import hmac
import logging
import requests
import json

import psycopg
from fastapi import FastAPI, Request, HTTPException

app = FastAPI()
logging.basicConfig(level=logging.INFO)

WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]


def get_db_connection():
    return psycopg.connect(
        host=os.environ["PGHOST"],
        port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
        sslmode="require"
    )
    

def log_sync_failure(data, error_message, status="PENDING", retryable=True):
    """Save a failed webhook in marketplace.webhook_sync_failures.

    Uses its own connection, so it still works when the main
    transaction has been rolled back.
    """
    try:
        if not isinstance(data, dict):
            data = {"raw_payload": str(data)}

        odoo_id = data.get("id")
        product_name = data.get("name")

        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO marketplace.webhook_sync_failures
                    (
                        odoo_product_id,
                        product_name,
                        webhook_payload,
                        sync_status,
                        retry_count,
                        max_retries,
                        last_error,
                        next_retry_at
                    )
                    VALUES (
                        %s, %s, %s::jsonb,
                        %s, 0, %s, %s,
                        CASE WHEN %s THEN CURRENT_TIMESTAMP ELSE NULL END
                    )
                    """,
                    (
                        odoo_id,
                        product_name,
                        json.dumps(data, default=str),
                        status,
                        5 if retryable else 0,
                        str(error_message)[:4000],
                        retryable,
                    )
                )

        logging.info(
            "Failure recorded for Odoo product ID: %s (status=%s)",
            odoo_id, status
        )

    except Exception:
        logging.exception(
            "Could not save webhook failure in Neon"
        )


def reject(data, message):
    """Log a validation failure, save it, and return a 400 to Odoo."""
    logging.warning("Webhook rejected: %s | payload=%s", message, data)
    log_sync_failure(data, message, status="VALIDATION_FAILED", retryable=False)
    raise HTTPException(status_code=400, detail=message)



def fetch_odoo_attributes(product_id):
    odoo_url = os.getenv("ODOO_URL", "").rstrip("/")
    api_key = os.getenv("ODOO_API_KEY")

    if not odoo_url or not api_key:
        raise HTTPException(
            status_code=500,
            detail="Odoo environment variables are missing"
        )

    headers = {
        "Authorization": f"bearer {api_key}",
        "Content-Type": "application/json"
    }

    def odoo_call(model, method, payload):
        url = f"{odoo_url}/json/2/{model}/{method}"

        response = requests.post(
            url,
            headers=headers,
            json=payload,
            timeout=30
        )

        if not response.ok:
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Odoo API error: {response.text[:1000]}"
            )

        return response.json()

    try:
        # Retrieve product attribute lines
        attribute_lines = odoo_call(
            "product.template.attribute.line",
            "search_read",
            {
                "domain": [
                    ["product_tmpl_id", "=", product_id]
                ],
                "fields": [
                    "attribute_id",
                    "value_ids"
                ],
                "limit": 200
            }
        )

        # Collect attribute value IDs
        value_ids = list({
            value_id
            for line in attribute_lines
            for value_id in line.get("value_ids", [])
        })

        # Retrieve attribute value names
        values = []

        if value_ids:
            values = odoo_call(
                "product.attribute.value",
                "read",
                {
                    "ids": value_ids,
                    "fields": [
                        "id",
                        "name",
                        "attribute_id"
                    ]
                }
            )

        value_map = {
            value["id"]: value
            for value in values
        }

        attributes = []

        for line in attribute_lines:
            attribute = line.get("attribute_id")

            if not attribute:
                continue

            for value_id in line.get("value_ids", []):
                value = value_map.get(value_id)

                if value:
                    attributes.append({
                        "attribute_id": attribute[0],
                        "attribute_name": attribute[1],
                        "attribute_value": value["name"]
                    })

        return attributes

    except requests.RequestException:
        logging.exception("Failed to retrieve Odoo attributes")
        raise HTTPException(
            status_code=502,
            detail="Could not retrieve product attributes from Odoo"
        )


@app.get("/")
def home():
    return {"status": "Odoo to Neon integration is running"}
@app.get("/db-check")
def db_check():
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT current_database(), current_user")
                result = cur.fetchone()

        return {
            "database_status": "Connected",
            "database": result[0],
            "user": result[1]
        }

    except Exception:
        logging.exception("Database connection test failed")
        raise HTTPException(
            status_code=500,
            detail="Database connection failed. Check Render logs."
        )


@app.post("/webhook/{secret}")
async def receive_product(request: Request, secret: str):

    if not hmac.compare_digest(secret, WEBHOOK_SECRET):
        raise HTTPException(status_code=401, detail="Unauthorized")

    try:
        data = await request.json()
    except Exception:
        body = (await request.body()).decode("utf-8", errors="replace")
        reject({"raw_payload": body[:4000]}, "Invalid JSON payload")

    if not isinstance(data, dict):
        reject({"raw_payload": data}, "Payload must be a JSON object")

    odoo_id = data.get("id")
    name = data.get("name")
    default_code = data.get("default_code")
    price = data.get("list_price") or 0
    description = data.get("description_sale") or None
    active = data.get("active", True)

    # Odoo sends empty fields as False, not None
    if not odoo_id or not name or not default_code:
        reject(data, "Product ID, name and internal reference are required")

    match = re.match(r"^M(\d+)-(.+)$", str(default_code).strip())

    if not match:
        reject(
            data,
            f"Invalid Internal Reference '{default_code}'. "
            "Expected format M{manufacturer_id}-{product_code}, e.g. M12-ABC100"
        )

    manufacturer_id = int(match.group(1))
    product_code = match.group(2)
    status = "ACTIVE" if active else "INACTIVE"
    try:
        attributes = fetch_odoo_attributes(odoo_id)

        with get_db_connection() as conn:
  
            with conn.cursor() as cur:

                # Confirm that the manufacturer exists
                cur.execute("""
                    SELECT 1
                    FROM marketplace.manufacturers
                    WHERE manufacturer_id = %s
                """, (manufacturer_id,))

                if cur.fetchone() is None:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Manufacturer {manufacturer_id} does not exist in Neon"
                    )

                # First: update using the Odoo product ID
                cur.execute("""
                    UPDATE marketplace.products
                    SET manufacturer_id = %s,
                        product_name = %s,
                        product_code = %s,
                        description = %s,
                        price = %s,
                        status = %s
                    WHERE odoo_product_id = %s
                """, (
                    manufacturer_id, name, product_code,
                    description, price, status, odoo_id
                ))

                # Second: if not found, match an existing Neon product
                if cur.rowcount == 0:
                    cur.execute("""
                        UPDATE marketplace.products
                        SET odoo_product_id = %s,
                            product_name = %s,
                            description = %s,
                            price = %s,
                            status = %s
                        WHERE manufacturer_id = %s
                          AND product_code = %s
                    """, (
                        odoo_id, name, description, price, status,
                        manufacturer_id, product_code
                    ))

                # Third: insert if no existing product was found
                if cur.rowcount == 0:
                    cur.execute("""
                        INSERT INTO marketplace.products
                        (
                            manufacturer_id,
                            odoo_product_id,
                            product_name,
                            product_code,
                            description,
                            price,
                            status
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """, (
                        manufacturer_id, odoo_id, name,
                        product_code, description, price, status
                    ))

                # Get the Neon product ID
                cur.execute(
                    """
                    SELECT product_id
                    FROM marketplace.products
                    WHERE odoo_product_id = %s
                    """,
                    (odoo_id,)
                )

                product_row = cur.fetchone()

                if not product_row:
                    raise HTTPException(
                        status_code=500,
                        detail="Product was not found in Neon"
                    )

                neon_product_id = product_row[0]

                # Delete old attribute configurations
                cur.execute(
                    """
                    DELETE FROM marketplace.product_configurations
                    WHERE product_id = %s
                    """,
                    (neon_product_id,)
                )

                # Insert latest attribute configurations
                for attribute in attributes:
                    cur.execute(
                        """
                        INSERT INTO marketplace.product_configurations
                        (
                            product_id,
                            attribute_id,
                            attribute_name,
                            attribute_value
                        )
                        VALUES (%s, %s, %s, %s)
                        """,
                        (
                            neon_product_id,
                            attribute["attribute_id"],
                            attribute["attribute_name"],
                            attribute["attribute_value"]
                        )
                    )

        return {
            "success": True,
            "odoo_product_id": odoo_id,
            "product_name": name,
            "message": "Product synchronized to Neon"
        }

    except HTTPException as exc:
        if exc.status_code >= 500:
            # Temporary problem (Odoo/Neon down): retry later
            log_sync_failure(data, exc.detail)
        else:
            # Bad data (e.g. manufacturer missing): retrying won't help
            logging.warning("Webhook rejected: %s | payload=%s", exc.detail, data)
            log_sync_failure(
                data, exc.detail,
                status="VALIDATION_FAILED", retryable=False
            )
        raise

    except Exception as exc:
        logging.exception("Product synchronization failed")
        log_sync_failure(data, str(exc))

        raise HTTPException(
            status_code=500,
            detail="Product synchronization failed. Check server logs."
        )




@app.get("/test-odoo")
def test_odoo():
    odoo_url = os.getenv("ODOO_URL", "").rstrip("/")
    api_key = os.getenv("ODOO_API_KEY")

    if not odoo_url or not api_key:
        raise HTTPException(
            status_code=500,
            detail="Odoo environment variables are missing"
        )

    url = f"{odoo_url}/json/2/product.template/search_read"

    headers = {
        "Authorization": f"bearer {api_key}",
        "Content-Type": "application/json",
        "User-Agent": "odoo-neon-integration"
    }

    payload = {
        "domain": [],
        "limit": 5,
        "fields": [
            "id",
            "name",
            "default_code",
            "list_price",
            "active"
        ]
    }
    try:
        response = requests.post(
            url,
            headers=headers,
            json=payload,
            timeout=30
        )

        if not response.ok:
            raise HTTPException(
                status_code=response.status_code,
                detail="Odoo API error: " + response.text[:1000]
            )

        return {
            "status": "SUCCESS",
            "message": "Connected to Odoo successfully",
            "product_data": response.json()
        }

    except requests.RequestException as error:
        raise HTTPException(
            status_code=502,
            detail=str(error)
        )

@app.get("/test-odoo-attributes")
def test_odoo_attributes(product_id: int = 1):
    odoo_url = os.getenv("ODOO_URL", "").rstrip("/")
    api_key = os.getenv("ODOO_API_KEY")

    headers = {
        "Authorization": f"bearer {api_key}",
        "Content-Type": "application/json"
    }

    def odoo_call(model, method, payload):
        url = f"{odoo_url}/json/2/{model}/{method}"

        response = requests.post(
            url,
            headers=headers,
            json=payload,
            timeout=30
        )

        if not response.ok:
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Odoo {model} error: {response.text[:1000]}"
            )

        return response.json()

    try:
        # 1. Retrieve product details
        products = odoo_call(
            "product.template",
            "read",
            {
                "ids": [product_id],
                "fields": [
                    "id",
                    "name",
                    "default_code",
                    "list_price"
                ]
            }
        )

        if not products:
            return {
                "status": "NOT_FOUND",
                "product_id": product_id
            }

        product = products[0]

        # 2. Retrieve attributes assigned to this product
        attribute_lines = odoo_call(
            "product.template.attribute.line",
            "search_read",
            {
                "domain": [
                    ["product_tmpl_id", "=", product_id]
                ],
                "fields": [
                    "attribute_id",
                    "value_ids"
                ],
                "limit": 200
            }
        )

        # 3. Collect all attribute value IDs
        value_ids = list({
            value_id
            for line in attribute_lines
            for value_id in line.get("value_ids", [])
        })

        # 4. Retrieve attribute value names
        values = []

        if value_ids:
            values = odoo_call(
                "product.attribute.value",
                "read",
                {
                    "ids": value_ids,
                    "fields": [
                        "id",
                        "name",
                        "attribute_id"
                    ]
                }
            )

        value_map = {
            value["id"]: value
            for value in values
        }

        # 5. Build dynamic attribute JSON
        attributes = []

        for line in attribute_lines:
            attribute = line.get("attribute_id")

            if not attribute:
                continue

            selected_values = []

            for value_id in line.get("value_ids", []):
                value = value_map.get(value_id)

                if value:
                    selected_values.append(value["name"])

            attributes.append({
                "attribute_id": attribute[0],
                "name": attribute[1],
                "values": selected_values
            })

        return {
            "status": "SUCCESS",
            "product": {
                "id": product["id"],
                "name": product["name"],
                "default_code": product.get("default_code"),
                "list_price": product["list_price"],
                "attributes": attributes
            }
        }

    except requests.RequestException as error:
        raise HTTPException(
            status_code=502,
            detail=str(error)
        )
