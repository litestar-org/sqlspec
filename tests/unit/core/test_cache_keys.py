from sqlspec.core.compiler import SQLProcessor
from sqlspec.core.parameters import structural_fingerprint
from sqlspec.core.statement import SQL, get_default_config


def test_sql_processor_cache_key_stability() -> None:
    config = get_default_config()
    processor = SQLProcessor(config)

    sql1 = "SELECT * FROM table WHERE id = ?"
    compiled1 = processor.compile(sql1, (1,))
    compiled2 = processor.compile(sql1, (2,))
    assert processor._cache_hits == 1
    assert compiled1.compiled_sql == compiled2.compiled_sql

    sql3 = "SELECT * FROM table WHERE id = ? AND active = ?"
    processor.compile(sql3, (1, True))
    assert len(processor._cache) == 2


def test_sql_hash_stability() -> None:
    sql1 = SQL("SELECT 1", (1,))
    sql2 = SQL("SELECT 1", (1,))

    assert hash(sql1) == hash(sql2)
    assert sql1 == sql2

    sql3 = SQL("SELECT 1", (2,))
    assert hash(sql1) != hash(sql3)
    assert sql1 != sql3


def test_structural_fingerprint_list_vs_tuple() -> None:
    config = get_default_config()
    processor = SQLProcessor(config)

    sql = "SELECT ?"
    fp_list = structural_fingerprint([1])
    fp_tuple = structural_fingerprint((1,))
    assert fp_list == fp_tuple

    processor.compile(sql, [1])
    processor.compile(sql, (1,))
    assert processor._cache_hits == 1


def test_execute_many_structural_fingerprint_ignores_batch_length() -> None:
    short_batch = [(1,), (2,)]
    long_batch = [(1,), (2,), (3,)]

    assert structural_fingerprint(short_batch, is_many=True) == structural_fingerprint(long_batch, is_many=True)
