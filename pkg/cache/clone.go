package cache

import (
	"reflect"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

type visitKey struct {
	typ    reflect.Type
	ptr    uintptr
	length int
}

var timeType = reflect.TypeFor[time.Time]()

func cloneValue[V any](val V, mode CloneMode, copier Copier[V], codec Codec) (V, Error) {
	switch mode {
	case CloneModes.AUTO:
		if copier != nil {
			return copier.Copy(val)
		}
		if self, ok := any(val).(Copier[V]); ok {
			return self.Copy(val)
		}
		return deepCopyValue(val), nil
	case CloneModes.DEEP_COPY:
		return deepCopyValue(val), nil
	case CloneModes.CODEC:
		if codec == nil {
			var zero V
			return zero, NewCacheError(CacheCodecErrorName, "codec cloning requires a configured codec")
		}
		raw, err := codec.Marshal(val)
		if err != nil {
			var zero V
			return zero, err
		}
		var out V
		if err := codec.Unmarshal(raw, &out); err != nil {
			var zero V
			return zero, err
		}
		return out, nil
	default:
		return val, nil
	}
}

// DeepCopy produces an isolated deep copy of val, preserving pointer/slice/map cycles
// and named pointer types while safely returning the typed zero value for nil interfaces.
func DeepCopy[V any](val V) V {
	return deepCopyValue(val)
}

func deepCopyValue[V any](val V) V {
	rv := reflect.ValueOf(&val).Elem()
	visited := make(map[visitKey]reflect.Value)
	out := deepCopyReflect(rv, visited)
	if out.Kind() == reflect.Interface && out.IsNil() {
		var zero V
		return zero
	}
	return out.Interface().(V)
}

func deepCopyReflect(src reflect.Value, visited map[visitKey]reflect.Value) reflect.Value {
	if src.Type() == timeType {
		return src
	}

	switch src.Kind() {
	case reflect.Pointer:
		if src.IsNil() {
			return reflect.Zero(src.Type())
		}
		vk := visitKey{ptr: src.Pointer(), typ: src.Type()}
		if existing, ok := visited[vk]; ok {
			return existing
		}
		dst := reflect.New(src.Type().Elem()).Convert(src.Type())
		visited[vk] = dst
		dst.Elem().Set(deepCopyReflect(src.Elem(), visited))
		return dst

	case reflect.Interface:
		if src.IsNil() {
			return reflect.Zero(src.Type())
		}
		dst := reflect.New(src.Type()).Elem()
		dst.Set(deepCopyReflect(src.Elem(), visited))
		return dst

	case reflect.Slice:
		if src.IsNil() {
			return reflect.Zero(src.Type())
		}
		if src.Len() == 0 {
			return reflect.MakeSlice(src.Type(), 0, 0)
		}
		vk := visitKey{ptr: src.Pointer(), typ: src.Type(), length: src.Len()}
		if existing, ok := visited[vk]; ok {
			return existing
		}
		dst := reflect.MakeSlice(src.Type(), src.Len(), src.Len())
		visited[vk] = dst
		for i := range src.Len() {
			dst.Index(i).Set(deepCopyReflect(src.Index(i), visited))
		}
		return dst

	case reflect.Array:
		dst := reflect.New(src.Type()).Elem()
		for i := range src.Len() {
			dst.Index(i).Set(deepCopyReflect(src.Index(i), visited))
		}
		return dst

	case reflect.Map:
		if src.IsNil() {
			return reflect.Zero(src.Type())
		}
		vk := visitKey{ptr: src.Pointer(), typ: src.Type()}
		if existing, ok := visited[vk]; ok {
			return existing
		}
		dst := reflect.MakeMapWithSize(src.Type(), src.Len())
		visited[vk] = dst
		iter := src.MapRange()
		for iter.Next() {
			k := deepCopyReflect(iter.Key(), visited)
			v := deepCopyReflect(iter.Value(), visited)
			dst.SetMapIndex(k, v)
		}
		return dst

	case reflect.Struct:
		if !src.CanAddr() {
			tmp := reflect.New(src.Type()).Elem()
			tmp.Set(src)
			src = tmp
		}
		dst := reflect.New(src.Type()).Elem()
		for i := range src.NumField() {
			sf := src.Field(i)
			df := dst.Field(i)
			if !df.CanSet() {
				df = UnprotectValue(df)
			}
			if !sf.CanInterface() {
				sf = UnprotectValue(sf)
			}
			df.Set(deepCopyReflect(sf, visited))
		}
		return dst

	default:
		return src
	}
}
