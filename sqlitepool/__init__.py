from .client import PooledSqliteClient

client_class = PooledSqliteClient

def get_client_class(db_info: dict):
    if db_info.get("credentials", {}).get("install_regexp_functions"):
        return PooledSqliteClient
    else:
        return PooledSqliteClient
