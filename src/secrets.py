import json
import warnings
from datetime import datetime, timezone

from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from prefect.blocks.system import Secret
from pydantic import BaseModel

from src.api_utils import async_retry
from src.aws.interface import AWS
from src.errors import SkillException

warnings.filterwarnings("ignore", category=RuntimeWarning)


SNOWFLAKE_PEM_BLOCK = "snowflake-pemkey"


class SnowflakeAuth(BaseModel):
    account: str
    user: str
    warehouse: str
    password: str | None = None


async def _load_prefect_json_block(block_name: str) -> dict:
    try:
        secret_block = Secret.load(block_name)
        raw = secret_block.get()
    except AttributeError as e:
        if "'coroutine' object has no attribute 'get'" in str(e):
            secret_block = await Secret.load(block_name)  # type: ignore
            raw = secret_block.get()
        else:
            raise

    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        return json.loads(raw)
    raise ValueError(f"Unexpected secret format for Prefect block {block_name!r}")


async def get_snowflake_auth() -> SnowflakeAuth:
    block_name = "prod-snowflake-role"
    data = await _load_prefect_json_block(block_name)
    return SnowflakeAuth(**data)


async def get_secret(block_name: str) -> dict:
    return await _load_prefect_json_block(block_name)


@async_retry(max_retries=5, retry_delay=3)
async def resolve_secrets(is_hippa: bool = False) -> SnowflakeAuth:
    del is_hippa  # reserved for hipa vs prod block selection
    return await get_snowflake_auth()


async def _load_prefect_secret_raw(block_name: str):
    try:
        secret_block = Secret.load(block_name)
        return secret_block.get()
    except AttributeError as e:
        if "'coroutine' object has no attribute 'get'" in str(e):
            secret_block = await Secret.load(block_name)  # type: ignore
            return secret_block.get()
        raise


def pem_to_der_private_key(pem: str, passphrase: str | bytes | None = None) -> bytes:
    if isinstance(passphrase, str):
        passphrase_bytes: bytes | None = passphrase.encode()
    else:
        passphrase_bytes = passphrase

    p_key = load_pem_private_key(
        pem.encode(), password=passphrase_bytes, backend=default_backend()
    )
    return p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def _parse_snowflake_pem_secret(raw) -> tuple[str, str | None]:
    if isinstance(raw, dict):
        pem = raw.get("private_key") or raw.get("pem") or raw.get("value")
        if not isinstance(pem, str):
            raise ValueError(
                f"Prefect block {SNOWFLAKE_PEM_BLOCK!r} dict must include "
                "'private_key', 'pem', or 'value' string field"
            )
        passphrase = raw.get("passphrase") or raw.get("password")
        return pem, passphrase if isinstance(passphrase, str) else None

    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return raw, None
        if isinstance(parsed, dict):
            return _parse_snowflake_pem_secret(parsed)
        if isinstance(parsed, str):
            return parsed, None

    raise ValueError(f"Unexpected secret format for Prefect block {SNOWFLAKE_PEM_BLOCK!r}")


async def get_snowflake_private_key() -> bytes:
    raw = await _load_prefect_secret_raw(SNOWFLAKE_PEM_BLOCK)
    pem, passphrase = _parse_snowflake_pem_secret(raw)
    return pem_to_der_private_key(pem, passphrase)


async def snowflake_connection_kwargs(
    snowflake_auth: SnowflakeAuth,
    *,
    private_key: bytes | None = None,
    database: str | None = None,
    schema: str | None = None,
    session_parameters: dict | None = None,
) -> dict:
    kwargs: dict = {
        "user": snowflake_auth.user,
        "account": snowflake_auth.account,
        "warehouse": snowflake_auth.warehouse,
        "private_key": private_key if private_key is not None else await get_snowflake_private_key(),
    }
    if database is not None:
        kwargs["database"] = database
    if schema is not None:
        kwargs["schema"] = schema
    if session_parameters is not None:
        kwargs["session_parameters"] = session_parameters
    return kwargs


def load_p8_key(p8_file_path: str, password: str | bytes):
    if isinstance(password, str):
        password = password.encode()

    with open(p8_file_path, "r") as key_file:
        private_key = key_file.read()

    return private_key


async def provision_snowflake_private_rsa_key_from_p8_file(
    user: str, sm_key_name: str, p8_file_path: str, password: str, aws: AWS
):
    key = load_p8_key(p8_file_path=p8_file_path, password=password)
    secret_values_dict = {
        "user": user,
        "password": password,
        "private_key": key,
        "last_rotate": datetime.now(timezone.utc).isoformat(),
    }
    res = aws.sm_update_secret(secret_id=sm_key_name, secret_values_dict=secret_values_dict)
    return res


def resolve_snowflake_private_key(aws: AWS, is_hippa: bool, pk_password: str):
    sm_env_key_name = ""
    if is_hippa:
        sm_env_key_name = "hipa_snowflake_private_key"
    else:
        sm_env_key_name = "prod_snowflake_private_key"
    secret = aws.sm_get_secret(secret_id=sm_env_key_name, full_secret=False)

    if secret is None or isinstance(secret, str):
        raise SkillException

    if not isinstance(secret["private_key"], str):
        raise SkillException

    return pem_to_der_private_key(secret["private_key"], pk_password)
