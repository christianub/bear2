from typing import Any, Type

import snowflake.connector

from src.secrets import resolve_secrets, snowflake_connection_kwargs
from src.snowflake import provision_schema
from src.upload_config import PY_SNOWFLAKE_DATATYPES_MAP, UploadConfig
from src.util import construct_schema_dict, construct_table_schema


def construct_create_table_statement_from_pydantic_model(Model: Type[Any], table_name: str, override: bool):
    schema_dict = construct_schema_dict(model=Model, pydatatype_sqltype_map=PY_SNOWFLAKE_DATATYPES_MAP)
    create_table_statement = construct_table_schema(
        table_name=table_name,
        schema_dict=schema_dict,
        pydatatype_sqltype_map=PY_SNOWFLAKE_DATATYPES_MAP,
        override=override,
    )

    return create_table_statement


async def provision_database_schema(database: str, api_name: str, is_hippa: bool):
    snowflake_auth = await resolve_secrets(is_hippa=is_hippa)

    upload_config = UploadConfig(api_name=api_name)

    connect_kwargs = await snowflake_connection_kwargs(
        snowflake_auth,
        database=database,
    )
    with snowflake.connector.connect(**connect_kwargs) as conn:
        provision_schema(upload_config=upload_config, snowflake_conn=conn, is_hippa=is_hippa)


async def provision_nonf_hippa_schema(api_name: str, is_hippa: bool):
    snowflake_auth = await resolve_secrets(is_hippa=is_hippa)

    upload_config = UploadConfig(api_name=api_name)

    connect_kwargs = await snowflake_connection_kwargs(
        snowflake_auth,
        database="HIPPA_DATABASE",
    )
    with snowflake.connector.connect(**connect_kwargs) as conn:
        provision_schema(upload_config=upload_config, snowflake_conn=conn, is_hippa=is_hippa)
