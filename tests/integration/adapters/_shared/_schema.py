"""Schema records for shared adapter contract tests."""

from dataclasses import dataclass


@dataclass(frozen=True)
class ContractRow:
    """Seed row used by adapter contract tests."""

    name: str
    value: int
    note: object | None = None


@dataclass(frozen=True)
class ContractTable:
    """SQL snippets for one contract-owned table."""

    name: str
    create_sql: str
    delete_sql: str
    insert_named_sql: str
    insert_qmark_sql: str
    select_by_name_named_sql: str
    select_by_name_qmark_sql: str
    select_count_sql: str
    select_ordered_sql: str
    pooling_create_sql: str = "CREATE TABLE {table} (id INTEGER PRIMARY KEY, value TEXT)"


DEFAULT_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            value INTEGER NOT NULL,
            note TEXT
        )
    """,
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)

DUCKDB_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            name VARCHAR NOT NULL,
            value INTEGER NOT NULL,
            note VARCHAR
        )
    """,
    pooling_create_sql="CREATE TABLE {table} (id INTEGER PRIMARY KEY, value VARCHAR)",
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)

MYSQL_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            id INT AUTO_INCREMENT PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            value INT NOT NULL,
            note TEXT
        )
    """,
    pooling_create_sql="CREATE TABLE {table} (id INT PRIMARY KEY, value VARCHAR(50))",
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)


MSSQL_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            id INT IDENTITY(1,1) PRIMARY KEY,
            name NVARCHAR(255) NOT NULL,
            value INT NOT NULL,
            note NVARCHAR(4000)
        )
    """,
    pooling_create_sql="CREATE TABLE {table} (id INT PRIMARY KEY, value NVARCHAR(50))",
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)


def build_bigquery_contract_table(table_name: str) -> ContractTable:
    """Build a BigQuery ContractTable for a fully-qualified table identifier.

    The BigQuery emulator hangs when a default dataset is configured, so the table
    is referenced by its fully-qualified ``project.dataset.table`` name everywhere.
    """
    return ContractTable(
        name=table_name,
        create_sql=f"CREATE OR REPLACE TABLE {table_name} (name STRING NOT NULL, value INT64 NOT NULL, note STRING)",
        delete_sql=f"DELETE FROM {table_name} WHERE TRUE",
        insert_named_sql=f"INSERT INTO {table_name} (name, value, note) VALUES (@name, @value, @note)",
        insert_qmark_sql=f"INSERT INTO {table_name} (name, value, note) VALUES (?, ?, ?)",
        select_by_name_named_sql=f"SELECT name, value, note FROM {table_name} WHERE name = @name",
        select_by_name_qmark_sql=f"SELECT name, value, note FROM {table_name} WHERE name = ?",
        select_count_sql=f"SELECT COUNT(*) AS count FROM {table_name}",
        select_ordered_sql=f"SELECT name, value, note FROM {table_name} ORDER BY value",
    )


ORACLE_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            id NUMBER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
            name VARCHAR2(255) NOT NULL,
            value NUMBER NOT NULL,
            note VARCHAR2(4000)
        )
    """,
    pooling_create_sql="CREATE TABLE {table} (id NUMBER PRIMARY KEY, value VARCHAR2(50))",
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)

DB2_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            id INTEGER NOT NULL GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            value INTEGER NOT NULL,
            note VARCHAR(4000)
        )
    """,
    pooling_create_sql="CREATE TABLE {table} (id INTEGER NOT NULL PRIMARY KEY, value VARCHAR(50))",
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)

POSTGRES_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            value INTEGER NOT NULL,
            note TEXT
        )
    """,
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)

DATABRICKS_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            name STRING NOT NULL,
            value INT NOT NULL,
            note STRING
        )
    """,
    pooling_create_sql="CREATE TABLE {table} (id INT, value STRING)",
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)

TERADATA_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE MULTISET TABLE contract_items (
            id INTEGER GENERATED BY DEFAULT AS IDENTITY NOT NULL,
            name VARCHAR(255) NOT NULL,
            value INTEGER NOT NULL,
            note VARCHAR(4000)
        ) PRIMARY INDEX (id)
    """,
    pooling_create_sql="CREATE MULTISET TABLE {table} (id INTEGER NOT NULL, value VARCHAR(50)) PRIMARY INDEX (id)",
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)

SQLANYWHERE_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            id INTEGER DEFAULT AUTOINCREMENT PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            value INTEGER NOT NULL,
            note VARCHAR(4000)
        )
    """,
    pooling_create_sql="CREATE TABLE {table} (id INTEGER PRIMARY KEY, value VARCHAR(50))",
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)

SYBASE_CONTRACT_TABLE = ContractTable(
    name="contract_items",
    create_sql="""
        CREATE TABLE contract_items (
            id INT IDENTITY PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            value INT NOT NULL,
            note VARCHAR(4000) NULL
        )
    """,
    pooling_create_sql="CREATE TABLE {table} (id INT PRIMARY KEY, value VARCHAR(50) NULL)",
    delete_sql="DELETE FROM contract_items",
    insert_named_sql="INSERT INTO contract_items (name, value, note) VALUES (:name, :value, :note)",
    insert_qmark_sql="INSERT INTO contract_items (name, value, note) VALUES (?, ?, ?)",
    select_by_name_named_sql="SELECT name, value, note FROM contract_items WHERE name = :name",
    select_by_name_qmark_sql="SELECT name, value, note FROM contract_items WHERE name = ?",
    select_count_sql="SELECT COUNT(*) AS count FROM contract_items",
    select_ordered_sql="SELECT name, value, note FROM contract_items ORDER BY value",
)
