package config

import (
	"encoding"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"
)

var (
	durationType        = reflect.TypeOf(time.Duration(0))
	textUnmarshalerType = reflect.TypeOf((*encoding.TextUnmarshaler)(nil)).Elem()
)

func applyEnvOverrides(target any, prefix string, lookup func(string) (string, bool)) error {
	rv := reflect.ValueOf(target)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil
	}
	elem := rv.Elem()
	if elem.Kind() != reflect.Struct {
		return nil
	}
	basePrefix := normalizePrefix(prefix)
	return applyStructEnv(elem, basePrefix, lookup)
}

func normalizePrefix(prefix string) string {
	p := strings.TrimSpace(prefix)
	if p == "" {
		return ""
	}
	p = strings.TrimRight(p, "_")
	if p == "" {
		return ""
	}
	return p + "_"
}

func applyStructEnv(v reflect.Value, prefix string, lookup func(string) (string, bool)) error {
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		fv := v.Field(i)
		if !fv.CanSet() {
			continue
		}

		tag := sf.Tag.Get("env")
		if tag == "-" {
			continue
		}

		// Handle nested structs (and pointers to structs) that do not implement TextUnmarshaler.
		if isPlainStruct(fv.Type()) {
			childPrefix := prefix
			if tag != "" {
				childPrefix = prefix + normalizePrefix(tag)
			}
			if err := applyStructEnv(fv, childPrefix, lookup); err != nil {
				return err
			}
			continue
		}
		if fv.Kind() == reflect.Pointer && isPlainStruct(fv.Type().Elem()) {
			childPrefix := prefix
			if tag != "" {
				childPrefix = prefix + normalizePrefix(tag)
			}
			// Only recurse into nil struct pointers if we allocate a probe and find a matching env var.
			if fv.IsNil() {
				probe := reflect.New(fv.Type().Elem())
				changed, err := applyStructEnvDetect(probe.Elem(), childPrefix, lookup)
				if err != nil {
					return err
				}
				if changed {
					fv.Set(probe)
				}
			} else {
				if err := applyStructEnv(fv.Elem(), childPrefix, lookup); err != nil {
					return err
				}
			}
			continue
		}

		if tag == "" {
			continue
		}

		envKey := prefix + tag
		raw, ok := lookup(envKey)
		if !ok {
			continue
		}
		if err := setFieldValue(fv, raw); err != nil {
			return fmt.Errorf("env %s: %w", envKey, err)
		}
	}
	return nil
}

func applyStructEnvDetect(v reflect.Value, prefix string, lookup func(string) (string, bool)) (bool, error) {
	t := v.Type()
	changed := false
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		fv := v.Field(i)
		if !fv.CanSet() {
			continue
		}
		tag := sf.Tag.Get("env")
		if tag == "-" {
			continue
		}
		if isPlainStruct(fv.Type()) {
			childPrefix := prefix
			if tag != "" {
				childPrefix = prefix + normalizePrefix(tag)
			}
			c, err := applyStructEnvDetect(fv, childPrefix, lookup)
			if err != nil {
				return false, err
			}
			if c {
				changed = true
			}
			continue
		}
		if fv.Kind() == reflect.Pointer && isPlainStruct(fv.Type().Elem()) {
			childPrefix := prefix
			if tag != "" {
				childPrefix = prefix + normalizePrefix(tag)
			}
			if fv.IsNil() {
				probe := reflect.New(fv.Type().Elem())
				c, err := applyStructEnvDetect(probe.Elem(), childPrefix, lookup)
				if err != nil {
					return false, err
				}
				if c {
					fv.Set(probe)
					changed = true
				}
			} else {
				c, err := applyStructEnvDetect(fv.Elem(), childPrefix, lookup)
				if err != nil {
					return false, err
				}
				if c {
					changed = true
				}
			}
			continue
		}
		if tag == "" {
			continue
		}
		envKey := prefix + tag
		raw, ok := lookup(envKey)
		if !ok {
			continue
		}
		if err := setFieldValue(fv, raw); err != nil {
			return false, fmt.Errorf("env %s: %w", envKey, err)
		}
		changed = true
	}
	return changed, nil
}

func isPlainStruct(t reflect.Type) bool {
	if t.Kind() != reflect.Struct {
		return false
	}
	if t.Implements(textUnmarshalerType) || reflect.PointerTo(t).Implements(textUnmarshalerType) {
		return false
	}
	return true
}

func setFieldValue(fv reflect.Value, raw string) error {
	if fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			fv.Set(reflect.New(fv.Type().Elem()))
		}
		return setFieldValue(fv.Elem(), raw)
	}

	if fv.CanAddr() && fv.Addr().Type().Implements(textUnmarshalerType) {
		tu := fv.Addr().Interface().(encoding.TextUnmarshaler)
		return tu.UnmarshalText([]byte(raw))
	}

	if fv.Type() == durationType {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return err
		}
		fv.SetInt(int64(d))
		return nil
	}

	switch fv.Kind() {
	case reflect.String:
		fv.SetString(raw)
	case reflect.Bool:
		b, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return err
		}
		fv.SetBool(b)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(strings.TrimSpace(raw), 10, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetUint(n)
	case reflect.Float32, reflect.Float64:
		n, err := strconv.ParseFloat(strings.TrimSpace(raw), fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetFloat(n)
	case reflect.Slice:
		if fv.Type().Elem().Kind() == reflect.String {
			if strings.TrimSpace(raw) == "" {
				fv.Set(reflect.ValueOf([]string{}))
				return nil
			}
			parts := strings.Split(raw, ",")
			out := make([]string, 0, len(parts))
			for _, p := range parts {
				out = append(out, strings.TrimSpace(p))
			}
			fv.Set(reflect.ValueOf(out))
			return nil
		}
		return fmt.Errorf("unsupported slice element type %s", fv.Type().Elem())
	default:
		return fmt.Errorf("unsupported field type %s", fv.Type())
	}
	return nil
}
