from __future__ import annotations

from contextlib import contextmanager

import redshift_connector


@contextmanager
def redshift_connection(host: str, port: int, database: str, user: str, password: str):
    connection = redshift_connector.connect(
        host=host,
        port=port,
        database=database,
        user=user,
        password=password,
    )
    try:
        yield connection
    finally:
        connection.close()


def execute_sql(connection, sql: str) -> None:
    cursor = connection.cursor()
    try:
        cursor.execute(sql)
        connection.commit()
    finally:
        cursor.close()
