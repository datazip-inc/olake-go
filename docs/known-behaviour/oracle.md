# Known behaviour: Oracle driver

The behaviour below is not a bug. It is by design. Checked on `staging` commit `26b78803`. Check the current code too. If a "When it IS a genuine bug" line holds, report it.

## OKB-ORACLE-0001 – `NUMBER(p,s)` as `decimal(p,s)` is exact; go-ora returns text, not float64

- **By design:** go-ora v2.8.24 decodes every NUMBER to exact text, never to a float64. Mapping `NUMBER(p,s)` to `decimal(p,s)` therefore loses no digits.
- **Where:** `drivers/oracle/internal/datatype_conversion.go:67-68`.
- **Example:** a `NUMBER(18,4)` column with the value 12345678901234.5678 arrives as exactly 12345678901234.5678.
- **When it IS a genuine bug:** a NUMBER value within 38 digits reaches the destination with changed digits.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1374#discussion_r4573768962

## OKB-ORACLE-0002 – A bare `NUMBER` does not fall into the int32 case

- **By design:** go-ora v2.8.24 reports a NUMBER without declared precision as precision 38 and scale 0xFF. It never reaches the case `scale == 0 && precision <= 9`, and stays a double, as in the schema.
- **Where:** `drivers/oracle/internal/datatype_conversion.go:89`.
- **Example:** a column declared as `NUMBER` is discovered and written as a double, not as a 32-bit integer.
- **When it IS a genuine bug:** a column declared as bare `NUMBER` is discovered or written as a 32-bit integer.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1374#discussion_r4549789138

## OKB-ORACLE-0003 – Scale -1 is not reached on the read path; the float marker arrives as 255

- **By design:** go-ora keeps the scale in one byte. Its marker for FLOAT and for an unconstrained NUMBER arrives as 255, never as -1. The code leaves 255 alone, and `NumericOf` keeps the column a double, which matches the catalog.
- **Where:** `drivers/oracle/internal/datatype_conversion.go:67`.
- **Example:** on Oracle 23, `FLOAT(5)` and `NUMBER(10,-1)` are both read as double.
- **When it IS a genuine bug:** a `FLOAT` or unconstrained `NUMBER` column is written as a decimal with a fixed scale.
- **Evidence:** https://github.com/datazip-inc/olake-go/pull/1374#discussion_r4573768980
