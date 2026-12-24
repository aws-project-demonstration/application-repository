"""
BANKNIFTY Open Interest Collector

Configuration:
- AWS mode (default): non-sensitive settings from SSM Parameter Store;
  Upstox and RDS credentials from AWS Secrets Manager.
- Local mode: set CONFIG_SOURCE=env and provide the documented environment
  variables (a .env file is supported for local development).

Expected SSM hierarchy:
  /banknifty-oi/<APP_ENV>/rds/host
  /banknifty-oi/<APP_ENV>/rds/port
  /banknifty-oi/<APP_ENV>/rds/database
  /banknifty-oi/<APP_ENV>/rds/sslmode
  /banknifty-oi/<APP_ENV>/rds/username
  /banknifty-oi/<APP_ENV>/rds/secret_arn
  /banknifty-oi/<APP_ENV>/upstox/secret_arn

Fixed demo settings (instrument key, API base URL, fetch interval,
log level and run_once) are defined in this Python file.

Expected Secrets Manager JSON:
  Upstox secret: {"upstox_token": "..."} (also accepts "access_token")
  RDS secret:    {"password": "..."}
"""

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, time as datetime_time
from decimal import Decimal
from uuid import uuid4
from zoneinfo import ZoneInfo

import boto3
import httpx
import psycopg
from dotenv import load_dotenv

# .env is useful locally; in EKS, environment variables and Pod Identity are used.
load_dotenv()

AWS_REGION = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "ap-south-1"

# Fixed demo settings: these do not need to be stored in SSM Parameter Store.
INSTRUMENT_KEY = "NSE_INDEX|Nifty Bank"
UPSTOX_BASE_URL = "https://api.upstox.com"
FETCH_INTERVAL = 30
LOG_LEVEL = "INFO"
RUN_ONCE = False

IST = ZoneInfo("Asia/Kolkata")
logger = logging.getLogger("banknifty-oi-collector")
shutdown_requested = False


def configure_logging(log_level="INFO"):
    level = getattr(logging, str(log_level).upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        stream=sys.stdout,
        force=True,
    )
    logger.setLevel(level)


def handle_shutdown(signum, frame):
    global shutdown_requested
    try:
        signal_name = signal.Signals(signum).name
    except ValueError:
        signal_name = str(signum)
    logger.info("Received %s; graceful shutdown requested.", signal_name)
    shutdown_requested = True


def read_local_config():
    """Read local development settings and credentials from environment/.env."""
    return {
        "instrument_key": os.getenv("INSTRUMENT_KEY", "NSE_INDEX|Nifty Bank"),
        "upstox_base_url": os.getenv(
            "UPSTOX_BASE_URL", "https://api.upstox.com/v2"
        ).rstrip("/"),
        "fetch_interval": int(os.getenv("FETCH_INTERVAL", "30")),
        "log_level": os.getenv("LOG_LEVEL", "INFO").upper(),
        "access_token": os.getenv("ACCESS_TOKEN"),
        "db_host": os.getenv("DB_HOST"),
        "db_port": int(os.getenv("DB_PORT", "5432")),
        "db_name": os.getenv("DB_NAME"),
        "db_user": os.getenv("DB_USER"),
        "db_password": os.getenv("DB_PASSWORD"),
        "db_sslmode": os.getenv("DB_SSLMODE", "require"),
        "run_once": os.getenv("RUN_ONCE", "false").strip().lower() == "true",
    }


def read_ssm_parameters(ssm_client, parameter_path):
    """
    Read parameters recursively and preserve nested keys.

    For example, /banknifty-oi/dev/rds/host becomes rds/host, not host.
    """
    parameters = {}
    paginator = ssm_client.get_paginator("get_parameters_by_path")

    normalized_path = parameter_path.rstrip("/") + "/"
    for page in paginator.paginate(
        Path=normalized_path,
        Recursive=True,
        WithDecryption=True,
    ):
        for item in page.get("Parameters", []):
            full_name = item["Name"]
            if not full_name.startswith(normalized_path):
                raise RuntimeError(
                    f"SSM returned a parameter outside requested path: {full_name}"
                )
            relative_name = full_name[len(normalized_path):]
            parameters[relative_name] = item["Value"]

    if not parameters:
        raise RuntimeError(
            f"No SSM parameters found under {normalized_path}"
        )
    return parameters


def read_secret(secrets_client, secret_id):
    """Read a JSON SecretString without logging its contents."""
    try:
        response = secrets_client.get_secret_value(SecretId=secret_id)
    except Exception as exc:
        raise RuntimeError(
            "Unable to retrieve a required Secrets Manager secret"
        ) from exc

    secret_string = response.get("SecretString")
    if not secret_string:
        raise RuntimeError("Secrets Manager secret must contain SecretString")

    try:
        secret = json.loads(secret_string)
    except json.JSONDecodeError as exc:
        raise RuntimeError(
            "Secrets Manager secret must contain valid JSON"
        ) from exc

    if not isinstance(secret, dict):
        raise RuntimeError("Secrets Manager secret must be a JSON object")
    return secret


def required_parameter(parameters, name):
    value = parameters.get(name)
    if value is None or str(value).strip() == "":
        raise RuntimeError(f"Missing SSM parameter: {name}")
    return value


def load_aws_config():
    app_env = os.getenv("APP_ENV", "dev").strip()
    if not app_env:
        raise RuntimeError("APP_ENV cannot be empty")

    parameter_path = os.getenv(
        "SSM_PARAMETER_PATH", f"/banknifty-oi/{app_env}/"
    )

    # Boto3 uses the default credential chain; EKS Pod Identity supplies
    # temporary credentials when this application runs inside EKS.
    session = boto3.session.Session(region_name=AWS_REGION)
    ssm_client = session.client("ssm")
    secrets_client = session.client("secretsmanager")

    # Retrieve SSM parameters BEFORE reading any values from the dictionary.
    # Nested parameter names are preserved, e.g. "rds/host".
    parameters = read_ssm_parameters(ssm_client, parameter_path)

    # Both secret ARNs are stored in SSM by the separate SSM Terraform stack.
    rds_secret_arn = required_parameter(parameters, "rds/secret_arn")
    upstox_secret_arn = required_parameter(parameters, "upstox/secret_arn")

    # Retrieve credentials from Secrets Manager. Never log secret contents.
    upstox_secret = read_secret(secrets_client, upstox_secret_arn)
    rds_secret = read_secret(secrets_client, rds_secret_arn)

    config = {
        # Fixed demo settings (not stored in SSM).
        "instrument_key": INSTRUMENT_KEY,
        "upstox_base_url": UPSTOX_BASE_URL.rstrip("/"),
        "fetch_interval": FETCH_INTERVAL,
        "log_level": LOG_LEVEL.upper(),
        "run_once": RUN_ONCE,

        # Non-sensitive RDS settings from SSM.
        "db_host": required_parameter(parameters, "rds/host"),
        "db_port": int(parameters.get("rds/port", "5432")),
        "db_name": required_parameter(parameters, "rds/database"),
        "db_sslmode": parameters.get("rds/sslmode", "require").lower(),
        "db_user": required_parameter(parameters, "rds/username"),

        # Credentials from Secrets Manager.
        # The Upstox secret currently uses the JSON key "upstox_token".
        # Keep "access_token" as a backward-compatible alternative.
        "access_token": (
            upstox_secret.get("upstox_token")
            or upstox_secret.get("access_token")
        ),
        "db_password": rds_secret.get("password"),
    }

    logger.info(
        "Loaded RDS configuration from SSM path %s (environment=%s).",
        parameter_path,
        app_env,
    )
    logger.info("Retrieved Upstox and RDS credentials from Secrets Manager.")
    return config


def validate_config(config):
    required_fields = (
        "instrument_key",
        "upstox_base_url",
        "access_token",
        "db_host",
        "db_name",
        "db_user",
        "db_password",
    )
    missing = [field for field in required_fields if not config.get(field)]
    if missing:
        raise RuntimeError(
            "Missing required application configuration: " + ", ".join(missing)
        )

    if config["fetch_interval"] <= 0:
        raise RuntimeError("FETCH_INTERVAL must be greater than zero")
    if not 1 <= config["db_port"] <= 65535:
        raise RuntimeError("RDS port must be between 1 and 65535")
    if config["db_sslmode"] not in {
        "disable", "allow", "prefer", "require", "verify-ca", "verify-full"
    }:
        raise RuntimeError("Invalid RDS SSL mode")
    if config["log_level"] not in {
        "CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"
    }:
        raise RuntimeError("LOG_LEVEL must be a valid Python logging level")


def load_config():
    """
    AWS is the default so an EKS deployment works without CONFIG_SOURCE.
    Set CONFIG_SOURCE=env explicitly for local .env-based development.
    """
    config_source = os.getenv("CONFIG_SOURCE", "aws").strip().lower()

    if config_source == "aws":
        config = load_aws_config()
    elif config_source == "env":
        config = read_local_config()
    else:
        raise RuntimeError("CONFIG_SOURCE must be either 'aws' or 'env'")

    validate_config(config)
    configure_logging(config["log_level"])
    logger.info("Application configuration validated (source=%s).", config_source)
    return config


def get_upstox_client(config):
    return httpx.Client(
        base_url=config["upstox_base_url"],
        headers={
            "Accept": "application/json",
            "Authorization": f"Bearer {config['access_token']}",
        },
        timeout=httpx.Timeout(20.0, connect=10.0),
    )


def upstox_get(client, endpoint, params):
    """GET with bounded retries for throttling, transient HTTP and network errors."""
    retryable_statuses = {429, 500, 502, 503, 504}
    last_error = None

    for attempt in range(4):
        try:
            response = client.get(endpoint, params=params)
            if response.status_code == 200:
                try:
                    payload = response.json()
                except ValueError as exc:
                    raise RuntimeError(
                        f"Upstox returned invalid JSON for {endpoint}"
                    ) from exc

                if not isinstance(payload, dict):
                    raise RuntimeError(
                        f"Unexpected Upstox response format for {endpoint}"
                    )
                if payload.get("status") == "error":
                    raise RuntimeError(
                        f"Upstox API reported an error for {endpoint}: "
                        f"{payload.get('errors', 'no error details')}"
                    )
                return payload

            if response.status_code not in retryable_statuses:
                raise RuntimeError(
                    f"Upstox API returned HTTP {response.status_code} "
                    f"for {endpoint}: {response.text[:500]}"
                )
            last_error = RuntimeError(
                f"Retryable Upstox HTTP status {response.status_code}"
            )

        except httpx.RequestError as exc:
            last_error = exc

        if attempt < 3:
            delay = min(8.0, 0.5 * (2 ** attempt))
            logger.warning(
                "Upstox request attempt %d/4 failed for %s; retrying in %.1fs.",
                attempt + 1, endpoint, delay,
            )
            time.sleep(delay)

    raise RuntimeError(
        f"Upstox request failed after retries for {endpoint}"
    ) from last_error


def get_current_month_expiry(client, instrument_key):
    response = upstox_get(
        client, "/v2/option/contract", {"instrument_key": instrument_key}
    )
    contracts = response.get("data") or []
    expiries = sorted({
        item["expiry"]
        for item in contracts
        if isinstance(item, dict) and item.get("expiry")
    })

    current_month = datetime.now(IST).strftime("%Y-%m")
    matching = [
        expiry for expiry in expiries
        if isinstance(expiry, str) and expiry.startswith(current_month)
    ]
    if not matching:
        raise RuntimeError(
            f"No BANKNIFTY expiry found for current month {current_month}; "
            f"available expiries={expiries}"
        )
    # BANKNIFTY is configured here for monthly expiry; select the last expiry
    # returned for the current calendar month.
    return matching[-1]


def get_21_strikes(client, expiry, instrument_key):
    response = upstox_get(
        client,
        "/v2/option/chain",
        {"instrument_key": instrument_key, "expiry_date": expiry},
    )
    chain = response.get("data") or []
    if len(chain) < 21:
        raise RuntimeError(
            f"Expected at least 21 option-chain strikes; received {len(chain)}"
        )

    try:
        chain = sorted(chain, key=lambda item: float(item["strike_price"]))
        spot_values = [
            float(item["underlying_spot_price"])
            for item in chain
            if item.get("underlying_spot_price") is not None
        ]
        if not spot_values:
            raise RuntimeError("Option-chain response does not contain spot price")
        spot = spot_values[0]
        atm_index = min(
            range(len(chain)),
            key=lambda index: abs(float(chain[index]["strike_price"]) - spot),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("Malformed Upstox option-chain response") from exc

    start, end = atm_index - 10, atm_index + 11
    if start < 0 or end > len(chain):
        raise RuntimeError(
            "Unable to select 10 strikes below and 10 strikes above ATM"
        )

    selected = chain[start:end]
    atm_strike = float(selected[10]["strike_price"])
    rows = []

    for item in selected:
        strike = item.get("strike_price")
        try:
            call = item["call_options"]["market_data"]
            put = item["put_options"]["market_data"]
            call_oi, call_prev_oi = int(call["oi"]), int(call["prev_oi"])
            put_oi, put_prev_oi = int(put["oi"]), int(put["prev_oi"])
            if min(call_oi, call_prev_oi, put_oi, put_prev_oi) < 0:
                raise ValueError("negative OI")
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError(
                f"Missing or invalid CE/PE OI data for strike {strike}"
            ) from exc

        rows.append({
            "strike_price": Decimal(str(strike)),
            "ce_oi": call_oi,
            "ce_change_oi": call_oi - call_prev_oi,
            "pe_oi": put_oi,
            "pe_change_oi": put_oi - put_prev_oi,
        })

    return Decimal(str(spot)), Decimal(str(atm_strike)), rows


def connect_db(config):
    return psycopg.connect(
        host=config["db_host"],
        port=config["db_port"],
        dbname=config["db_name"],
        user=config["db_user"],
        password=config["db_password"],
        sslmode=config["db_sslmode"],
        connect_timeout=10,
        application_name="banknifty-oi-collector",
    )


def ensure_schema(config):
    """
    Create the expected table and index if absent.

    This is not a migration: an already-existing table with a different schema
    must be migrated separately rather than silently altered by the collector.
    """
    with connect_db(config) as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS oi_snapshots (
                    id BIGSERIAL PRIMARY KEY,
                    snapshot_id UUID NOT NULL,
                    trading_date DATE NOT NULL,
                    expiry_date DATE NOT NULL,
                    snapshot_time TIMESTAMPTZ NOT NULL,
                    spot_price NUMERIC(12,2) NOT NULL,
                    atm_strike NUMERIC(10,2) NOT NULL,
                    strike_price NUMERIC(10,2) NOT NULL,
                    ce_oi BIGINT NOT NULL CHECK (ce_oi >= 0),
                    ce_change_oi BIGINT NOT NULL DEFAULT 0,
                    pe_oi BIGINT NOT NULL CHECK (pe_oi >= 0),
                    pe_change_oi BIGINT NOT NULL DEFAULT 0,
                    CONSTRAINT uq_snapshot_strike
                        UNIQUE (snapshot_id, strike_price)
                )
            """)
            cursor.execute("""
                CREATE INDEX IF NOT EXISTS ix_oi_snapshots_trading_date_time
                ON oi_snapshots (trading_date, snapshot_time)
            """)
    logger.info("Database schema check completed for oi_snapshots.")


def save_snapshot(config, expiry, snapshot_time, spot, atm_strike, rows):
    strikes = {row["strike_price"] for row in rows}
    if len(rows) != 21 or len(strikes) != 21:
        raise RuntimeError("Snapshot must contain exactly 21 unique strikes")

    snapshot_id = uuid4()
    trading_date = snapshot_time.date()
    expiry_date = datetime.strptime(expiry, "%Y-%m-%d").date()

    insert_sql = """
        INSERT INTO oi_snapshots (
            snapshot_id, trading_date, expiry_date, snapshot_time,
            spot_price, atm_strike, strike_price,
            ce_oi, ce_change_oi, pe_oi, pe_change_oi
        ) VALUES (
            %(snapshot_id)s, %(trading_date)s, %(expiry_date)s, %(snapshot_time)s,
            %(spot_price)s, %(atm_strike)s, %(strike_price)s,
            %(ce_oi)s, %(ce_change_oi)s, %(pe_oi)s, %(pe_change_oi)s
        )
    """

    records = [
        {
            "snapshot_id": snapshot_id,
            "trading_date": trading_date,
            "expiry_date": expiry_date,
            "snapshot_time": snapshot_time,
            "spot_price": spot,
            "atm_strike": atm_strike,
            **row,
        }
        for row in rows
    ]

    # psycopg's connection context commits on success and rolls back on failure.
    with connect_db(config) as connection:
        with connection.cursor() as cursor:
            cursor.executemany(insert_sql, records)

    return snapshot_id


def collect_once(client, config):
    expiry = get_current_month_expiry(client, config["instrument_key"])
    spot, atm_strike, rows = get_21_strikes(
        client, expiry, config["instrument_key"]
    )
    snapshot_time = datetime.now(IST)
    snapshot_id = save_snapshot(
        config, expiry, snapshot_time, spot, atm_strike, rows
    )
    logger.info(
        "Snapshot saved: id=%s expiry=%s spot=%s atm=%s strikes=%d time=%s",
        snapshot_id, expiry, spot, atm_strike, len(rows),
        snapshot_time.isoformat(),
    )


def market_status(now=None):
    """Simple weekday/session gate; exchange holidays are not checked here."""
    now = now or datetime.now(IST)
    if now.weekday() >= 5:
        return "NON_TRADING_DAY"
    if now.time() < datetime_time(9, 15):
        return "BEFORE_OPEN"
    if now.time() >= datetime_time(15, 30):
        return "CLOSED"
    return "OPEN"


def main():
    global shutdown_requested
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    # Bootstrap logging ensures configuration/startup failures appear in pod logs.
    configure_logging(os.getenv("LOG_LEVEL", "INFO"))
    logger.info("Starting BANKNIFTY OI collector.")

    config = load_config()
    interval = config["fetch_interval"]

    logger.info(
        "Collector initialized: source=%s environment=%s interval=%ss run_once=%s",
        os.getenv("CONFIG_SOURCE", "aws").lower(),
        os.getenv("APP_ENV", "dev"),
        interval,
        config["run_once"],
    )

    client = None
    try:
        ensure_schema(config)
        client = get_upstox_client(config)

        if config["run_once"]:
            collect_once(client, config)
            return

        while not shutdown_requested:
            status = market_status()

            if status in ("NON_TRADING_DAY", "CLOSED"):
                logger.info("Market session is closed (%s); exiting.", status)
                break

            if status == "BEFORE_OPEN":
                logger.info("Waiting for market open at 09:15 IST.")
                time.sleep(min(interval, 30))
                continue

            cycle_started = time.monotonic()
            try:
                collect_once(client, config)
            except Exception:
                logger.exception(
                    "Collection cycle failed; collector will retry next cycle."
                )

            elapsed = time.monotonic() - cycle_started
            sleep_seconds = max(0.0, interval - elapsed)
            if sleep_seconds and not shutdown_requested:
                time.sleep(sleep_seconds)

    finally:
        if client is not None:
            client.close()
        logger.info("BANKNIFTY OI collector stopped.")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        # Do not suppress startup failures: Kubernetes must see a non-zero exit.
        configure_logging(os.getenv("LOG_LEVEL", "INFO"))
        logger.exception("BANKNIFTY OI collector terminated during startup/runtime.")
        raise
