package registry

// Avro values decoded into map[string]any can arrive wrapped in a union branch ({"string": "x"})
// or unwrapped, depending on the schema. The helpers below accept both forms.

var unionBranches = map[string]bool{
	"null": true, "string": true, "long": true, "int": true, "boolean": true,
	"array": true, "enum": true, "double": true, "float": true, "bytes": true,
}

func unwrap(v any) any {
	m, ok := v.(map[string]any)
	if !ok || len(m) != 1 {
		return v
	}
	for branch, inner := range m {
		if !unionBranches[branch] {
			return v
		}
		if branch == "null" {
			return nil
		}
		return inner
	}
	return v
}

func str(m map[string]any, key string) string {
	s, _ := unwrap(m[key]).(string)
	return s
}

func boolField(m map[string]any, key string) bool {
	b, _ := unwrap(m[key]).(bool)
	return b
}

func int64Field(m map[string]any, key string) (int64, bool) {
	switch n := unwrap(m[key]).(type) {
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	}
	return 0, false
}

func int64Or(m map[string]any, key string, def int64) int64 {
	if n, ok := int64Field(m, key); ok {
		return n
	}
	return def
}

func strs(m map[string]any, key string) []string {
	var out []string
	switch arr := unwrap(m[key]).(type) {
	case []any:
		for _, item := range arr {
			if s, ok := unwrap(item).(string); ok {
				out = append(out, s)
			}
		}
	case []string:
		out = append(out, arr...)
	}
	return out
}
