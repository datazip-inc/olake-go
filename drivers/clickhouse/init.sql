CREATE DATABASE IF NOT EXISTS testdb;
CREATE DATABASE IF NOT EXISTS olake_integration;

CREATE TABLE IF NOT EXISTS testdb.users
(
    id UInt32,
    name String,
    age UInt32,
    updated_at DateTime
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO testdb.users VALUES
    (1, 'Alice', 25, now()),
    (2, 'Bob', 30, now()),
    (3, 'Charlie', 28, now());


CREATE TABLE IF NOT EXISTS testdb.timestamp_users
(
    id UInt32,
    name String,
    updated_at DateTime('UTC')
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO testdb.timestamp_users VALUES
    (1, 'Alice', '2026-12-01 10:00:00'),
    (2, 'Bob', '2026-12-02 10:00:00'),
    (3, 'Charlie', '2026-12-03 10:00:00');


CREATE TABLE IF NOT EXISTS testdb.datatype_test
(
    id UInt32,
    active Bool,
    large_number UInt64,
    amount Decimal(10, 2),
    large_decimal Decimal256(10),
    description Nullable(String),
    status LowCardinality(String),
    created_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO testdb.datatype_test VALUES
(
    1,
    true,
    18446744073709551615,
    12345.67,
    1234567890123456789012345678901234567890.1234567890,
    NULL,
    'Active',
    '2026-12-09 10:30:00.123456'
);


CREATE TABLE IF NOT EXISTS testdb.complex_types
(
    id UInt32,
    numbers Array(Int32),
    tags Array(String),
    attributes Map(String, String),
    details Tuple(name String, age UInt32),
    nested_numbers Array(Array(Int32)),
    nullable_numbers Array(Nullable(Int32))
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO testdb.complex_types VALUES
(
    1,
    [10, 20, 30],
    ['Go', 'ClickHouse'],
    {'city': 'Kolkata', 'country': 'India'},
    ('Alice', 25),
    [[1, 2], [3, 4]],
    [10, NULL, 30]
);

CREATE TABLE IF NOT EXISTS testdb.large_integer_users
(
    id Int64,
    name String
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO testdb.large_integer_users VALUES
    (9007199254740992, 'Alice'),
    (9007199254740993, 'Bob'),
    (9007199254740994, 'Charlie');


CREATE TABLE IF NOT EXISTS testdb.empty_users
(
    id Int64,
    name String
)
ENGINE = MergeTree
ORDER BY id;

-- Distributed table fixture
CREATE TABLE IF NOT EXISTS testdb.distributed_users
AS testdb.users
ENGINE = Distributed('default', 'testdb', 'users', id);