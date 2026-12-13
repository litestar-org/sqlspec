# Parameters

Python database drivers disagree on parameter placeholder syntax: PostgreSQL `asyncpg` and `psqlpy` expect `$1, $2`, `psycopg` and MySQL drivers expect `%s`, SQLite and ODBC drivers expect `?`, Oracle expects `:1` or `:name`, and Spanner GoogleSQL expects `@name`. SQLSpec's parameter compiler lets you write readable parameters once and translates them to each adapter's wire format automatically.

## Named and Positional Binding

Pass named parameters as keyword arguments (`status="active"`) or as a dictionary (`{"status": "active"}`), and positional parameters as positional arguments or a tuple/list:

```{ .python title="docs/examples/drivers/parameter_binding.py" }
--8<-- "docs/examples/drivers/parameter_binding.py:example"
```

When a named parameter (`:status`) appears multiple times, SQLSpec binds it once by name and expands positional placeholders (`$1`, `?`, `%s`) in occurrence order for positional-only drivers.

### Reusable SQL Statement Objects

Beyond passing SQL strings directly to `session.select(...)` (see [Querying](querying.md) and named queries in [SQL Files](sql-files.md)), you can construct an explicit `SQL` statement with pre-bound parameters and run or inspect it across sessions:

```python
from sqlspec import SQL, SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig

spec = SQLSpec()
config = spec.add_config(
    SqliteConfig(connection_config={"database": ":memory:"})
)

with spec.provide_session(config) as session:
    session.execute(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, role TEXT)"
    )
    session.execute(
        "INSERT INTO users (email, role) VALUES (:email, :role)",
        email="ada@example.com",
        role="admin",
    )

    lookup = SQL("SELECT id, email FROM users WHERE role = :role", role="admin")
    admins = session.select(lookup)
    assert admins == [{"id": 1, "email": "ada@example.com"}]
```

### Batched Parameter Sequences

`execute_many` accepts either a sequence of positional tuples or a sequence of named parameter dictionaries, compiling the parameter layout once for the entire batch:

```python
session.execute_many(
    "INSERT INTO users (email, role) VALUES (:email, :role)",
    [
        {"email": "grace@example.com", "role": "maintainer"},
        {"email": "linus@example.com", "role": "reviewer"},
    ],
)
```

## Cross-Dialect Placeholder Translation

<figure class="sqlspec-diagram">
  <img src="../assets/diagrams/parameter-pipeline-light.svg#only-light" alt="SQLSpec 4-stage parameter parsing, SQLGlot normalization, AST filtering, and wire placeholder transformation pipeline" loading="lazy" />
  <img src="../assets/diagrams/parameter-pipeline-dark.svg#only-dark" alt="SQLSpec 4-stage parameter parsing, SQLGlot normalization, AST filtering, and wire placeholder transformation pipeline" loading="lazy" />
</figure>

Each statement passes through four compilation stages (`Parse Parameters`, `SQLGlot-Compatible SQL`, `SQLGlot Normalize & Filter`, and `Apply Parameter Transforms`) before reaching the driver.

--8<-- "tools/docs/includes/parameter_pipeline_explorer.html"

| Input Style Written in SQL | Example | `asyncpg` | `sqlite` | `duckdb` | `spanner` |
| --- | --- | --- | --- | --- | --- |
| Named colon (`:name`) | `WHERE status = :status` | `WHERE status = $1` | `WHERE status = :status` | `WHERE status = ?` | `WHERE status = @status` |
| Positional qmark (`?`) | `WHERE id = ?` | `WHERE id = $1` | `WHERE id = ?` | `WHERE id = ?` | `WHERE id = @param_0` |
| Positional numeric (`$1`) | `WHERE id = $1` | `WHERE id = $1` | `WHERE id = ?` | `WHERE id = $1` | `WHERE id = @param_0` |

String literals (`'active:1'`), SQL comments, PostgreSQL type casts (`value::text`), and JSONB operators are preserved by the lexer without false-positive placeholder rewriting:

- **Bracket identifiers**: `[my col]` never contains placeholders on SQLite or the SQL Server family (SQL Server, Sybase, SQL Anywhere).
- **Nested block comments**: `/* outer /* inner */ still comment */` skips placeholders across the entire outer comment on PostgreSQL-family dialects and DuckDB.
- **Array subscripts**: PostgreSQL and DuckDB subscripts (`arr[?]`, `[1, 2, 3][:2]`) retain their placeholders.
- **Unclosed literals or comments**: An unclosed string literal, quoted identifier, or comment hides every placeholder after it, raising a parameter-count error instead of misbinding values.
- **`psycopg` literal `%` escaping**: SQL written with `?`, `:name`, or `$1` keeps `'100%'` and `'a%%b'` unchanged on the wire; only `%s` or `%(name)s` queries use `%%` to escape a literal percent sign.

## Script Parameters

`execute_script(sql, parameters)` splits the script and delivers each statement only the parameters it uses:

- **Bound parameter statements**: Statements starting with `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `WITH`, `VALUES`, `CALL`, or `EXEC` (plus `BEGIN` and `DECLARE` blocks on Oracle) bind parameters like ordinary queries.
- **Escaped literal statements**: Statements that cannot bind parameters—such as DDL, `SET`, `PRAGMA`, `DO`, `NOTIFY`, `COPY`, and `VACUUM`—receive escaped literal values instead.
- **Consumption and errors**: Positional placeholders consume values in script order, numeric `$1` placeholders renumber per statement, and a missing named parameter raises `SQLSpecError`.

## Keep Parameter Styles Consistent When Using Filters

Composable `StatementFilter` objects (`LimitOffsetFilter`, `BeforeAfterFilter`, `SearchFilter`, `InCollectionFilter`) append **named** parameters such as `:limit` and `:offset` to the compiled statement.

- Do not mix positional placeholders (`?` with a tuple/list) and `StatementFilter` objects in the same call.
- Named parameter resolution takes precedence when both styles appear, preventing clean positional matching.
- Bind primary query arguments as named parameters whenever attaching filters:

```python
from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.core import LimitOffsetFilter

spec = SQLSpec()
config = spec.add_config(
    SqliteConfig(connection_config={"database": ":memory:"})
)

with spec.provide_session(config) as session:
    session.execute(
        "CREATE TABLE tasks (id INTEGER PRIMARY KEY, owner_id INTEGER, title TEXT)"
    )
    session.execute(
        "INSERT INTO tasks (owner_id, title) VALUES (:owner_id, :title)",
        owner_id=7,
        title="Write docs",
    )

    page_filter = LimitOffsetFilter(limit=20, offset=0)
    rows = session.select(
        "SELECT id, title FROM tasks WHERE owner_id = :owner_id ORDER BY id",
        page_filter,
        owner_id=7,
    )
```

## Dialect Type Inference Tips

Certain binary-protocol drivers require explicit SQL casts when a parameter appears inside a polymorphic function call:

- **PostgreSQL `asyncpg` inside `jsonb_build_object`**: Wrap untyped string parameters as `CAST(:name AS text)` so PostgreSQL can infer the parameter OID during statement preparation.
- **PostgreSQL JSONB `?` existence operator**: On drivers or builders where `?` is configured as a positional placeholder, prefer `jsonb_exists(payload, :key)` or named `:key` styles so operator tokens stay unambiguous.
- **Collection membership (`WHERE id IN ...`)**: Prefer `InCollectionFilter("id", values)` or `sql.select(...).where_in("id", values)` over manual string join templates.

## Recap

- Prefer `:named` parameters for multi-argument queries, especially whenever `StatementFilter` objects are attached.
- Use positional parameters (`?` or `$1`) for short single-argument lookups and tight `execute_many` tuple batches.
- Never interpolate untrusted values into SQL strings with f-strings; bind values as parameters and restrict dynamic identifiers to validated allowlists.
