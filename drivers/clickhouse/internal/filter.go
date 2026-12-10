package driver

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/datazip-inc/olake/types"
)

func buildClickHouseFilter(
	stream types.StreamInterface,
) (string, []any, error) {

	filter, isLegacy, err := stream.GetFilter()

	if err != nil {
		return "", nil, err
	}

	if len(filter.Conditions) == 0 {
		return "", nil, nil
	}

	logicalOperator := strings.ToUpper(
		strings.TrimSpace(filter.LogicalOperator),
	)

	if len(filter.Conditions) > 1 {
		if logicalOperator != "AND" &&
			logicalOperator != "OR" {
			return "", nil, fmt.Errorf(
				"unsupported logical operator: %s",
				logicalOperator,
			)
		}
	}

	var conditions []string
	var args []any

	for _, condition := range filter.Conditions {

		if strings.TrimSpace(condition.Column) == "" {
			return "", nil, fmt.Errorf(
				"filter column cannot be empty",
			)
		}

		if _, err := stream.Schema().GetType(
			condition.Column,
		); err != nil {
			return "", nil, fmt.Errorf(
				"unknown filter column: %s",
				condition.Column,
			)
		}

		switch condition.Operator {
		case "=", "!=", ">", "<", ">=", "<=":
		default:
			return "", nil, fmt.Errorf(
				"unsupported filter operator: %s",
				condition.Operator,
			)
		}

		column := quoteIdentifier(condition.Column)
		value := condition.Value

		if isLegacy {
			raw := fmt.Sprint(value)

			switch {
			case strings.HasPrefix(raw, "\"") &&
				strings.HasSuffix(raw, "\"") &&
				len(raw) >= 2:

				value = raw[1 : len(raw)-1]

			case strings.EqualFold(raw, "null"):
				value = nil

			case strings.EqualFold(raw, "true"):
				value = true

			case strings.EqualFold(raw, "false"):
				value = false

			default:
				if n, err := strconv.ParseInt(
					raw, 10, 64,
				); err == nil {
					value = n

				} else if n, err := strconv.ParseUint(
					raw, 10, 64,
				); err == nil {
					value = n

				} else if n, err := strconv.ParseFloat(
					raw, 64,
				); err == nil &&
					!math.IsNaN(n) &&
					!math.IsInf(n, 0) {
					value = n

				} else {
					value = raw
				}
			}
		}

		if value == nil {
			switch condition.Operator {
			case "=":
				conditions = append(
					conditions, column+" IS NULL",
				)

			case "!=":
				conditions = append(
					conditions, column+" IS NOT NULL",
				)

			default:
				return "", nil, fmt.Errorf(
					"operator %s cannot be used with NULL",
					condition.Operator,
				)
			}

			continue
		}

		switch v := value.(type) {
		case string, bool, int, int64, uint64:
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return "", nil, fmt.Errorf(
					"invalid numeric filter value",
				)
			}
		default:
			return "", nil, fmt.Errorf(
				"unsupported filter value type: %T",
				value,
			)
		}

		conditions = append(
			conditions,
			fmt.Sprintf(
				"%s %s ?",
				column,
				condition.Operator,
			),
		)

		args = append(args, value)
	}

	return strings.Join(
		conditions,
		" "+logicalOperator+" ",
	), args, nil
}
