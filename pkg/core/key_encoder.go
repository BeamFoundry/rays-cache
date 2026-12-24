package core

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"time"

	. "github.com/BeamFoundry/rays/pkg/lang"
)

const (
	maxRawKeyLength = 160
	decimalBase     = 10
	bitSize64       = 64
)

// DefaultKeyEncoder encodes comparable Go keys deterministically without delimiter collisions.
type DefaultKeyEncoder[K comparable] struct{}

// EncodeKey converts key into a deterministic string representation.
func (DefaultKeyEncoder[K]) EncodeKey(key K) (string, Error) {
	switch v := any(key).(type) {
	case string:
		return v, nil
	case int:
		return strconv.Itoa(v), nil
	case int8:
		return strconv.FormatInt(int64(v), decimalBase), nil
	case int16:
		return strconv.FormatInt(int64(v), decimalBase), nil
	case int32:
		return strconv.FormatInt(int64(v), decimalBase), nil
	case int64:
		return strconv.FormatInt(v, decimalBase), nil
	case uint:
		return strconv.FormatUint(uint64(v), decimalBase), nil
	case uint8:
		return strconv.FormatUint(uint64(v), decimalBase), nil
	case uint16:
		return strconv.FormatUint(uint64(v), decimalBase), nil
	case uint32:
		return strconv.FormatUint(uint64(v), decimalBase), nil
	case uint64:
		return strconv.FormatUint(v, decimalBase), nil
	case uintptr:
		return strconv.FormatUint(uint64(v), decimalBase), nil
	case bool:
		return strconv.FormatBool(v), nil
	case float32:
		return strconv.FormatUint(uint64(math.Float32bits(v)), 16), nil
	case float64:
		return strconv.FormatUint(math.Float64bits(v), 16), nil
	case encoding.TextMarshaler:
		b, err := v.MarshalText()
		if err != nil {
			return "", NewCacheWrappedError(CacheCodecErrorName, err, "key", key)
		}
		return string(b), nil
	case fmt.Stringer:
		return v.String(), nil
	default:
		var buf bytes.Buffer
		if err := encodeCanonicalValue(&buf, reflect.ValueOf(key)); err != nil {
			return "", err
		}
		return finalizeKey(buf.String()), nil
	}
}

// EncodeArgsKey builds a collision-free length-prefixed canonical key for a prefix and arbitrary arguments.
// Two distinct tuples such as ("a:b", "c") and ("a", "b:c") always produce distinct keys.
func EncodeArgsKey(prefix string, args ...any) (string, Error) {
	var buf bytes.Buffer
	writeLengthPrefixed(&buf, prefix)
	buf.WriteByte('#')
	buf.WriteString(strconv.Itoa(len(args)))
	for _, arg := range args {
		buf.WriteByte('|')
		if err := encodeCanonicalValue(&buf, reflect.ValueOf(arg)); err != nil {
			return "", err
		}
	}
	return finalizeKey(buf.String()), nil
}

func finalizeKey(raw string) string {
	if len(raw) <= maxRawKeyLength {
		return raw
	}
	sum := sha256.Sum256([]byte(raw))
	return "h:" + hex.EncodeToString(sum[:])
}

func writeLengthPrefixed(buf *bytes.Buffer, s string) {
	buf.WriteString(strconv.Itoa(len(s)))
	buf.WriteByte(':')
	buf.WriteString(s)
}

func encodeCanonicalValue(buf *bytes.Buffer, rv reflect.Value) Error {
	if !rv.IsValid() {
		buf.WriteString("nil")
		return nil
	}

	if rv.CanInterface() {
		if t, ok := rv.Interface().(time.Time); ok {
			buf.WriteString("T:")
			writeLengthPrefixed(buf, t.UTC().Format(time.RFC3339Nano))
			return nil
		}
		if tm, ok := rv.Interface().(encoding.TextMarshaler); ok {
			if rv.Kind() != reflect.Pointer || !rv.IsNil() {
				b, err := tm.MarshalText()
				if err != nil {
					return NewCacheWrappedError(CacheCodecErrorName, err)
				}
				buf.WriteString("M:")
				writeLengthPrefixed(buf, rv.Type().String())
				buf.WriteByte('=')
				writeLengthPrefixed(buf, string(b))
				return nil
			}
		}
	}

	switch rv.Kind() {
	case reflect.Bool:
		buf.WriteString("b:")
		buf.WriteString(strconv.FormatBool(rv.Bool()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		buf.WriteString("i:")
		buf.WriteString(strconv.FormatInt(rv.Int(), decimalBase))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		buf.WriteString("u:")
		buf.WriteString(strconv.FormatUint(rv.Uint(), decimalBase))
	case reflect.Float32, reflect.Float64:
		buf.WriteString("f:")
		buf.WriteString(strconv.FormatFloat(rv.Float(), 'g', -1, bitSize64))
	case reflect.String:
		buf.WriteString("s:")
		writeLengthPrefixed(buf, rv.String())
	case reflect.Pointer, reflect.Interface:
		if rv.IsNil() {
			buf.WriteString("nil")
			return nil
		}
		buf.WriteString("p:")
		return encodeCanonicalValue(buf, rv.Elem())
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			buf.WriteString("nil[]")
			return nil
		}
		buf.WriteString("[")
		buf.WriteString(strconv.Itoa(rv.Len()))
		buf.WriteByte(':')
		for i := range rv.Len() {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := encodeCanonicalValue(buf, rv.Index(i)); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case reflect.Map:
		if rv.IsNil() {
			buf.WriteString("nil{}")
			return nil
		}
		return encodeCanonicalMap(buf, rv)
	case reflect.Struct:
		return encodeCanonicalStruct(buf, rv)
	default:
		return NewCacheError(CacheCodecErrorName, "unsupported key value kind", "kind", rv.Kind().String())
	}
	return nil
}

func encodeCanonicalMap(buf *bytes.Buffer, rv reflect.Value) Error {
	type kv struct {
		key string
		val reflect.Value
	}
	items := make([]kv, 0, rv.Len())
	iter := rv.MapRange()
	for iter.Next() {
		var kb bytes.Buffer
		if err := encodeCanonicalValue(&kb, iter.Key()); err != nil {
			return err
		}
		items = append(items, kv{key: kb.String(), val: iter.Value()})
	}
	slices.SortFunc(items, func(a, b kv) int {
		return cmp.Compare(a.key, b.key)
	})
	buf.WriteString("{")
	buf.WriteString(strconv.Itoa(len(items)))
	buf.WriteByte(':')
	for i, item := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		writeLengthPrefixed(buf, item.key)
		buf.WriteByte('=')
		if err := encodeCanonicalValue(buf, item.val); err != nil {
			return err
		}
	}
	buf.WriteByte('}')
	return nil
}

func encodeCanonicalStruct(buf *bytes.Buffer, rv reflect.Value) Error {
	rt := rv.Type()
	buf.WriteString("S:")
	writeLengthPrefixed(buf, rt.String())
	buf.WriteByte('{')
	for i := range rt.NumField() {
		if i > 0 {
			buf.WriteByte(',')
		}
		writeLengthPrefixed(buf, rt.Field(i).Name)
		buf.WriteByte('=')
		if err := encodeCanonicalValue(buf, rv.Field(i)); err != nil {
			return err
		}
	}
	buf.WriteByte('}')
	return nil
}
