package seaweedfs

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"strings"
)

// anyWithNumber is an unmarshal option that retains the raw text of JSON
// numbers when the target type is any.
// This preserves full integer precision for values beyond 2^53.
var anyWithNumber = jsonv2.WithUnmarshalers(
	jsonv2.UnmarshalFromFunc(func(dec *jsontext.Decoder, v *any) error {
		if dec.PeekKind() != '0' {
			return errors.ErrUnsupported // not a number — fall through to default
		}
		tok, err := dec.ReadToken()
		if err != nil {
			return err
		}
		*v = jsontext.Value(tok.String())
		return nil
	}),
)

func decodeJSONValue(raw string) (any, error) {
	dec := jsontext.NewDecoder(strings.NewReader(raw))
	var value any
	if err := jsonv2.UnmarshalDecode(dec, &value, anyWithNumber); err != nil {
		return nil, err
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, errors.New("invalid JSON: unexpected data after the top-level value")
	}
	return value, nil
}

func normalizeJSONString(raw string) (string, error) {
	value, err := decodeJSONValue(raw)
	if err != nil {
		return "", err
	}
	return marshalSorted(value)
}

func policiesSemanticallyEqual(a string, b string) bool {
	na, errA := normalizePolicyDocument(a)
	nb, errB := normalizePolicyDocument(b)
	if errA == nil && errB == nil {
		return na == nb
	}
	return strings.TrimSpace(a) == strings.TrimSpace(b)
}

func normalizePolicyDocument(raw string) (string, error) {
	value, err := decodeJSONValue(raw)
	if err != nil {
		return "", err
	}

	value = omitNullJSONValues(value)
	document, ok := value.(map[string]any)
	if !ok {
		return "", errors.New("policy document must be a JSON object")
	}
	statements, ok := document["Statement"].([]any)
	if !ok {
		if statement, isObject := document["Statement"].(map[string]any); isObject {
			statements = []any{statement}
			document["Statement"] = statements
		}
	}
	for _, rawStatement := range statements {
		statement, ok := rawStatement.(map[string]any)
		if !ok {
			continue
		}
		if sid, ok := statement["Sid"].(string); ok && sid == "" {
			delete(statement, "Sid")
		}
		if conditions, ok := statement["Condition"].(map[string]any); ok {
			for _, rawOperator := range conditions {
				operator, ok := rawOperator.(map[string]any)
				if !ok {
					continue
				}
				for key, conditionValue := range operator {
					if _, isList := conditionValue.([]any); !isList {
						operator[key] = []any{conditionValue}
					}
				}
			}
		}
		for _, key := range []string{"Action", "NotAction", "Resource", "NotResource"} {
			if item, ok := statement[key].(string); ok {
				if key == "Resource" && item == "" {
					delete(statement, key)
					continue
				}
				statement[key] = []any{item}
			}
			if key == "Resource" {
				if items, ok := statement[key].([]any); ok && len(items) == 1 && items[0] == "" {
					delete(statement, key)
				}
			}
		}
	}
	normalized, err := marshalSorted(value)
	if err != nil {
		return "", err
	}
	return normalized, nil
}

// marshalSorted marshals v to JSON with object keys sorted alphabetically,
// matching the behaviour of encoding/json v1 which always sorted map keys.
func marshalSorted(v any) (string, error) {
	raw, err := jsonv2.Marshal(v)
	if err != nil {
		return "", err
	}
	val := jsontext.Value(raw)
	if err := val.Format(jsontext.ReorderRawObjects(true)); err != nil {
		return "", err
	}
	return string(val), nil
}

func omitNullJSONValues(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			if child == nil {
				delete(typed, key)
				continue
			}
			typed[key] = omitNullJSONValues(child)
		}
	case []any:
		for i, child := range typed {
			typed[i] = omitNullJSONValues(child)
		}
	}
	return value
}
