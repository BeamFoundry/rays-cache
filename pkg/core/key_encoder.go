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
	maxRawKeyLength   = 160
	maxCanonicalSteps = 4096
	maxCanonicalBytes = 64 * 1024
	decimalBase       = 10
	hexBase           = 16
)

var timeType = reflect.TypeFor[time.Time]()

type canonicalVisitKey struct {
	typ    reflect.Type
	ptr    uintptr
	length int
	kind   reflect.Kind
}

type canonicalEncoder struct {
	active           map[canonicalVisitKey]struct{}
	steps            int
	totalBytes       int
	rejectPointers   bool
	normalizeNegZero bool
}

// DefaultKeyEncoder encodes comparable Go keys deterministically without delimiter collisions.
// Concrete primitive keys preserve compact, human-readable representations; interface-typed keys
// and composite structs include runtime type identity. Pointer-bearing keys are rejected because
// Go maps compare pointers by address rather than dereferenced value — provide a custom [KeyEncoder]
// if pointer keys are required.
type DefaultKeyEncoder[K comparable] struct{}

// EncodeKey converts key into a deterministic string representation.
func (DefaultKeyEncoder[K]) EncodeKey(key K) (string, Error) {
	if reflect.TypeFor[K]().Kind() == reflect.Interface {
		return encodeCanonicalRoot(reflect.ValueOf(key), true)
	}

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
		if v == 0 {
			v = 0
		}
		return strconv.FormatUint(uint64(math.Float32bits(v)), hexBase), nil
	case float64:
		if v == 0 {
			v = 0
		}
		return strconv.FormatUint(math.Float64bits(v), hexBase), nil
	}

	rv := reflect.ValueOf(key)
	if rv.Kind() == reflect.Pointer {
		return "", NewCacheError(CacheCodecErrorName, "pointer cache keys require a custom KeyEncoder", "type", rv.Type().String())
	}

	switch v := any(key).(type) {
	case encoding.TextMarshaler:
		b, err := v.MarshalText()
		if err != nil {
			return "", NewCacheWrappedError(CacheCodecErrorName, err, "key", key)
		}
		return string(b), nil
	case fmt.Stringer:
		return v.String(), nil
	default:
		return encodeCanonicalRoot(rv, true)
	}
}

// EncodeArgsKey builds a collision-free length-prefixed canonical key for a prefix and arbitrary arguments.
// Two distinct tuples such as ("a:b", "c") and ("a", "b:c") or differently typed values such as int(1) and int64(1)
// always produce distinct keys.
func EncodeArgsKey(prefix string, args ...any) (string, Error) {
	enc := &canonicalEncoder{
		active: make(map[canonicalVisitKey]struct{}),
	}
	var buf bytes.Buffer
	writeLengthPrefixed(&buf, prefix)
	buf.WriteByte('#')
	buf.WriteString(strconv.Itoa(len(args)))
	for _, arg := range args {
		buf.WriteByte('|')
		if err := enc.encodeValue(&buf, reflect.ValueOf(arg)); err != nil {
			return "", err
		}
	}
	return finalizeKey(buf.String()), nil
}

func encodeCanonicalRoot(rv reflect.Value, rejectPointers bool) (string, Error) {
	enc := &canonicalEncoder{
		active:           make(map[canonicalVisitKey]struct{}),
		rejectPointers:   rejectPointers,
		normalizeNegZero: rejectPointers,
	}
	var buf bytes.Buffer
	if err := enc.encodeValue(&buf, rv); err != nil {
		return "", err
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

func writeTypePrefix(buf *bytes.Buffer, rt reflect.Type) {
	writeLengthPrefixed(buf, rt.String())
	buf.WriteByte(':')
}

func (e *canonicalEncoder) checkBudget(n int) Error {
	e.steps++
	e.totalBytes += n
	if e.steps > maxCanonicalSteps || e.totalBytes > maxCanonicalBytes {
		return NewCacheError(CacheCodecErrorName, "canonical key exceeds complexity budget")
	}
	return nil
}

func (e *canonicalEncoder) encodeValue(buf *bytes.Buffer, rv reflect.Value) Error {
	if err := e.checkBudget(1); err != nil {
		return err
	}
	if !rv.IsValid() {
		buf.WriteString("nil")
		return nil
	}

	rt := rv.Type()
	if rv.Kind() == reflect.Pointer {
		if e.rejectPointers {
			return NewCacheError(CacheCodecErrorName, "pointer cache keys require a custom KeyEncoder", "type", rt.String())
		}
		if rv.IsNil() {
			buf.WriteString("nil(")
			writeLengthPrefixed(buf, rt.String())
			buf.WriteByte(')')
			return nil
		}
	}

	if rv.CanInterface() {
		if rt == timeType {
			t, _ := rv.Interface().(time.Time)
			buf.WriteString("T:")
			writeLengthPrefixed(buf, t.UTC().Format(time.RFC3339Nano))
			return nil
		}
		if tm, ok := rv.Interface().(encoding.TextMarshaler); ok {
			b, err := tm.MarshalText()
			if err != nil {
				return NewCacheWrappedError(CacheCodecErrorName, err)
			}
			if err := e.checkBudget(len(b)); err != nil {
				return err
			}
			buf.WriteString("M:")
			writeLengthPrefixed(buf, rt.String())
			buf.WriteByte('=')
			writeLengthPrefixed(buf, string(b))
			return nil
		}
	}

	switch rv.Kind() {
	case reflect.Bool:
		buf.WriteString("b:")
		writeTypePrefix(buf, rt)
		buf.WriteString(strconv.FormatBool(rv.Bool()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		buf.WriteString("i:")
		writeTypePrefix(buf, rt)
		buf.WriteString(strconv.FormatInt(rv.Int(), decimalBase))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		buf.WriteString("u:")
		writeTypePrefix(buf, rt)
		buf.WriteString(strconv.FormatUint(rv.Uint(), decimalBase))
	case reflect.Float32:
		f := float32(rv.Float())
		if e.normalizeNegZero && f == 0 {
			f = 0
		}
		buf.WriteString("f:")
		writeTypePrefix(buf, rt)
		buf.WriteString(strconv.FormatUint(uint64(math.Float32bits(f)), hexBase))
	case reflect.Float64:
		f := rv.Float()
		if e.normalizeNegZero && f == 0 {
			f = 0
		}
		buf.WriteString("f:")
		writeTypePrefix(buf, rt)
		buf.WriteString(strconv.FormatUint(math.Float64bits(f), hexBase))
	case reflect.String:
		s := rv.String()
		if err := e.checkBudget(len(s)); err != nil {
			return err
		}
		buf.WriteString("s:")
		writeTypePrefix(buf, rt)
		writeLengthPrefixed(buf, s)
	case reflect.Pointer:
		vk := canonicalVisitKey{typ: rt, ptr: rv.Pointer(), kind: reflect.Pointer}
		if _, seen := e.active[vk]; seen {
			return NewCacheError(CacheCodecErrorName, "cyclic pointer in canonical key", "type", rt.String())
		}
		e.active[vk] = struct{}{}
		defer delete(e.active, vk)
		buf.WriteString("p:")
		writeTypePrefix(buf, rt)
		return e.encodeValue(buf, rv.Elem())
	case reflect.Interface:
		if rv.IsNil() {
			buf.WriteString("nil(")
			writeLengthPrefixed(buf, rt.String())
			buf.WriteByte(')')
			return nil
		}
		return e.encodeValue(buf, rv.Elem())
	case reflect.Slice, reflect.Array:
		return e.encodeSequence(buf, rv)
	case reflect.Map:
		return e.encodeMap(buf, rv)
	case reflect.Struct:
		return e.encodeStruct(buf, rv)
	default:
		return NewCacheError(CacheCodecErrorName, "unsupported key value kind", "kind", rv.Kind().String())
	}
	return nil
}

func (e *canonicalEncoder) encodeSequence(buf *bytes.Buffer, rv reflect.Value) Error {
	rt := rv.Type()
	if rv.Kind() == reflect.Slice {
		if rv.IsNil() {
			buf.WriteString("nil[](")
			writeLengthPrefixed(buf, rt.String())
			buf.WriteByte(')')
			return nil
		}
		if rv.Len() > 0 {
			vk := canonicalVisitKey{typ: rt, ptr: rv.Pointer(), length: rv.Len(), kind: reflect.Slice}
			if _, seen := e.active[vk]; seen {
				return NewCacheError(CacheCodecErrorName, "cyclic slice in canonical key", "type", rt.String())
			}
			e.active[vk] = struct{}{}
			defer delete(e.active, vk)
		}
	}
	buf.WriteByte('[')
	writeTypePrefix(buf, rt)
	buf.WriteString(strconv.Itoa(rv.Len()))
	buf.WriteByte(':')
	for i := range rv.Len() {
		if i > 0 {
			buf.WriteByte(',')
		}
		if err := e.encodeValue(buf, rv.Index(i)); err != nil {
			return err
		}
	}
	buf.WriteByte(']')
	return nil
}

func (e *canonicalEncoder) encodeMap(buf *bytes.Buffer, rv reflect.Value) Error {
	rt := rv.Type()
	if rv.IsNil() {
		buf.WriteString("nil{}(")
		writeLengthPrefixed(buf, rt.String())
		buf.WriteByte(')')
		return nil
	}
	vk := canonicalVisitKey{typ: rt, ptr: rv.Pointer(), kind: reflect.Map}
	if _, seen := e.active[vk]; seen {
		return NewCacheError(CacheCodecErrorName, "cyclic map in canonical key", "type", rt.String())
	}
	e.active[vk] = struct{}{}
	defer delete(e.active, vk)

	type kv struct {
		key string
		val string
	}
	items := make([]kv, 0, rv.Len())
	iter := rv.MapRange()
	for iter.Next() {
		var kb bytes.Buffer
		if err := e.encodeValue(&kb, iter.Key()); err != nil {
			return err
		}
		var vb bytes.Buffer
		if err := e.encodeValue(&vb, iter.Value()); err != nil {
			return err
		}
		items = append(items, kv{key: kb.String(), val: vb.String()})
	}
	slices.SortFunc(items, func(a, b kv) int {
		if c := cmp.Compare(a.key, b.key); c != 0 {
			return c
		}
		return cmp.Compare(a.val, b.val)
	})
	buf.WriteByte('{')
	writeTypePrefix(buf, rt)
	buf.WriteString(strconv.Itoa(len(items)))
	buf.WriteByte(':')
	for i, item := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		writeLengthPrefixed(buf, item.key)
		buf.WriteByte('=')
		writeLengthPrefixed(buf, item.val)
	}
	buf.WriteByte('}')
	return nil
}

func (e *canonicalEncoder) encodeStruct(buf *bytes.Buffer, rv reflect.Value) Error {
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
		if err := e.encodeValue(buf, rv.Field(i)); err != nil {
			return err
		}
	}
	buf.WriteByte('}')
	return nil
}
