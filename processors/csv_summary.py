import csv
from decimal import Decimal, DecimalException, ROUND_HALF_UP, localcontext

from protocol import MAX_CONTROL, MAX_FILE, ServiceError

csv.field_size_limit(MAX_FILE)


def summarize_csv(path):
    try:
        with path.open(encoding="utf-8-sig", newline="") as source:
            records = (row for row in csv.reader(source, strict=True) if row)
            header = [name.strip() for name in next(records, [])]
            if not header or any(not name for name in header) or len(set(header)) != len(header):
                raise ServiceError("INVALID_CSV", "CSV headers must be non-empty and unique after trimming.")
            columns = [[] for _ in header]
            row_count = 0
            for row in records:
                if len(row) != len(header):
                    raise ServiceError("INVALID_CSV", f"Data record {row_count + 1} has an incorrect field count.")
                row_count += 1
                for values, cell in zip(columns, row):
                    if cell.strip():
                        values.append(cell.strip())
    except UnicodeError:
        raise ServiceError("INVALID_UTF8", "CSV input must be valid UTF-8.") from None
    except csv.Error as exc:
        raise ServiceError("INVALID_CSV", str(exc)) from None

    result = []
    for name, values in zip(header, columns):
        try:
            numbers = [Decimal(value) for value in values]
        except DecimalException:
            numbers = []
        if values and numbers and all(number.is_finite() for number in numbers):
            try:
                # Keep input precision through summation and round only the final mean
                precision = max(28, max(n.adjusted() for n in numbers)
                                - min(n.as_tuple().exponent for n in numbers)
                                + len(str(len(numbers))) + 10)
                if precision > MAX_CONTROL:
                    raise ServiceError("NUMERIC_RANGE", "Numeric precision exceeds the control-message limit.")
                with localcontext() as context:
                    context.prec = precision
                    mean = (sum(numbers) / Decimal(len(numbers))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                result.append({"name": name, "value_count": len(numbers),
                               "min": min(numbers), "max": max(numbers), "mean": mean})
            except (DecimalException, ValueError, OverflowError):
                raise ServiceError("NUMERIC_RANGE", "Numeric values exceed the supported decimal range.") from None
        else:
            result.append({"name": name, "non_empty_count": len(values)})
    return {"data_row_count": row_count, "columns": result}
