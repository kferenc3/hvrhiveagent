"""
Tests for hvrhiveagent.convert_datatypes — SQL datatype mapping from source types.
"""
import hvrhiveagent


# ---------------------------------------------------------------------------
# number
# ---------------------------------------------------------------------------

def test_number_scale_and_precision():
    assert hvrhiveagent.convert_datatypes('number', {'precision': 10, 'scale': 2}) == "decimal(10,2)"


def test_number_precision_lte_9():
    assert hvrhiveagent.convert_datatypes('number', {'precision': 9}) == "int"


def test_number_precision_lte_18():
    assert hvrhiveagent.convert_datatypes('number', {'precision': 18}) == "bigint"
    assert hvrhiveagent.convert_datatypes('number', {'precision': 10}) == "bigint"


def test_number_precision_gt_18():
    assert hvrhiveagent.convert_datatypes('number', {'precision': 19}) == "decimal(19,0)"
    assert hvrhiveagent.convert_datatypes('number', {'precision': 38}) == "decimal(38,0)"


def test_number_no_attrs():
    assert hvrhiveagent.convert_datatypes('number', {}) == "double"


# ---------------------------------------------------------------------------
# varchar / varchar2
# ---------------------------------------------------------------------------

def test_varchar2_with_charlen():
    assert hvrhiveagent.convert_datatypes('varchar2', {'charlen': 100}) == "varchar(100)"


def test_varchar_with_charlen():
    assert hvrhiveagent.convert_datatypes('varchar', {'charlen': 200}) == "varchar(200)"


def test_varchar_bytelen_only():
    assert hvrhiveagent.convert_datatypes('varchar', {'bytelen': 150}) == "varchar(150)"


def test_varchar_no_attrs():
    assert hvrhiveagent.convert_datatypes('varchar', {}) == "varchar(255)"


# ---------------------------------------------------------------------------
# char
# ---------------------------------------------------------------------------

def test_char_length_lte_1000():
    assert hvrhiveagent.convert_datatypes('char', {'bytelen': 10}) == "char(10)"
    assert hvrhiveagent.convert_datatypes('char', {'charlen': 500}) == "char(500)"


def test_char_length_gt_1000():
    assert hvrhiveagent.convert_datatypes('char', {'charlen': 2000}) == "varchar(2000)"
    assert hvrhiveagent.convert_datatypes('char', {'bytelen': 1001}) == "varchar(1001)"


def test_char_no_attrs():
    assert hvrhiveagent.convert_datatypes('char', {}) == "char(10)"


# ---------------------------------------------------------------------------
# date / time types
# ---------------------------------------------------------------------------

def test_date_types_return_timestamp():
    assert hvrhiveagent.convert_datatypes('date', {}) == "timestamp"
    assert hvrhiveagent.convert_datatypes('datetime', {}) == "timestamp"
    assert hvrhiveagent.convert_datatypes('date2', {}) == "timestamp"


def test_smalldatetime():
    assert hvrhiveagent.convert_datatypes('smalldatetime', {}) == "timestamp"


def test_ansidate():
    assert hvrhiveagent.convert_datatypes('ansidate', {}) == "date"


def test_time_mysql():
    assert hvrhiveagent.convert_datatypes('time (mysql)', {}) == "varchar(25)"


# ---------------------------------------------------------------------------
# nvarchar / large text
# ---------------------------------------------------------------------------

def test_nvarchar_with_charlen():
    assert hvrhiveagent.convert_datatypes('nvarchar', {'charlen': 300}) == "varchar(300)"


def test_nvarchar_no_attrs():
    assert hvrhiveagent.convert_datatypes('nvarchar', {}) == "varchar(255)"


def test_nvarchar_max():
    assert hvrhiveagent.convert_datatypes('nvarchar(max)', {}) == "string"


def test_varchar_max():
    assert hvrhiveagent.convert_datatypes('varchar(max)', {}) == "string"


def test_ntext():
    assert hvrhiveagent.convert_datatypes('ntext', {}) == "string"


# ---------------------------------------------------------------------------
# integer types
# ---------------------------------------------------------------------------

def test_int_variants():
    assert hvrhiveagent.convert_datatypes('int', {}) == "int"
    assert hvrhiveagent.convert_datatypes('integer', {}) == "int"
    assert hvrhiveagent.convert_datatypes('int4', {}) == "int"


def test_bigint():
    assert hvrhiveagent.convert_datatypes('bigint', {}) == "bigint"


def test_smallint():
    assert hvrhiveagent.convert_datatypes('smallint', {}) == "smallint"


def test_tinyint():
    assert hvrhiveagent.convert_datatypes('tinyint', {}) == "smallint"


# ---------------------------------------------------------------------------
# bit
# ---------------------------------------------------------------------------

def test_bit():
    assert hvrhiveagent.convert_datatypes('bit', {}) == "boolean"


def test_bit_mysql_with_bitlen():
    assert hvrhiveagent.convert_datatypes('bit (mysql)', {'bitlen': 8}) == "varchar(8)"


def test_bit_mysql_no_attrs():
    assert hvrhiveagent.convert_datatypes('bit (mysql)', {}) == "varchar(1)"


# ---------------------------------------------------------------------------
# numeric
# ---------------------------------------------------------------------------

def test_numeric_scale_and_precision():
    assert hvrhiveagent.convert_datatypes('numeric', {'precision': 12, 'scale': 4}) == "decimal(12,4)"


def test_numeric_precision_only():
    assert hvrhiveagent.convert_datatypes('numeric', {'precision': 15}) == "decimal(15, 0)"


def test_numeric_no_attrs():
    assert hvrhiveagent.convert_datatypes('numeric', {}) == "double"


# ---------------------------------------------------------------------------
# unknown / fallback
# ---------------------------------------------------------------------------

def test_unknown_type_falls_back_to_varchar255():
    assert hvrhiveagent.convert_datatypes('uuid', {}) == "varchar(255)"
    assert hvrhiveagent.convert_datatypes('xml', {}) == "varchar(255)"
