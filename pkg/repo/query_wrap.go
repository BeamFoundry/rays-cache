package repo

import (
	"context"
	"reflect"
	"strings"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

var errorInterfaceType = reflect.TypeFor[error]()

// WrapQueryFunc decorates a reflection-generated repository query function (such as those created
// by rays-orm or rays-data-mongo in PostConstruct) according to its `@:"Cache{...}"` / `@:"CacheSkip"` /
// `@:"CacheEvict{...}"` field tags.
//
// Calls passing non-nil func arguments (e.g. non-empty variadic ...OrmQueryFunc / ...MongoQueryFunc)
// or returning non-cacheable Stream[T] types automatically bypass caching.
func (r *RepositoryCache[T, K]) WrapQueryFunc(
	field *reflect.StructField,
	baseFn func([]reflect.Value) []reflect.Value,
) (func([]reflect.Value) []reflect.Value, Error) {
	if baseFn == nil {
		return nil, NewCacheError(CacheConfigErrorName, "base query function cannot be nil", "field", field.Name)
	}
	fieldMeta, ok := r.meta.Fields[field.Name]
	if !ok {
		var err Error
		fieldMeta, err = ParseFieldCacheTag(field)
		if err != nil {
			return nil, err
		}
	}

	if fieldMeta.Mode == FieldCacheSkip {
		return baseFn, nil
	}

	ft := field.Type
	if fieldMeta.Mode == FieldCacheEvict || fieldMeta.Mode == FieldCacheEvictAll {
		return r.wrapEvictFunc(field, &fieldMeta, baseFn)
	}

	if !isCacheableReturnSignature(ft) {
		return baseFn, nil
	}

	qc, err := r.queryCacheFor(&fieldMeta)
	if err != nil {
		return nil, err
	}

	keyPrefix := field.Name
	if fieldMeta.Key != "" {
		keyPrefix = fieldMeta.Key
	}

	var entryOpts []EntryOption
	if fieldMeta.HasTTL {
		entryOpts = append(entryOpts, WithTTL(fieldMeta.TTL))
	}
	if fieldMeta.HasTTI {
		entryOpts = append(entryOpts, WithTTI(fieldMeta.TTI))
	}
	if fieldMeta.L1Only || r.meta.L1Only {
		entryOpts = append(entryOpts, WithSkipL2())
	}

	cacheNil := r.meta.CacheNil
	if fieldMeta.HasCacheNil {
		cacheNil = fieldMeta.CacheNil
	}
	txAware := r.meta.TxAware && !fieldMeta.BypassTx
	hasErrOut := hasTrailingError(ft)
	primaryOutType := ft.Out(0)

	return func(args []reflect.Value) []reflect.Value {
		if r.txProvider.ShouldBypassRead(txAware) || hasDynamicFuncArg(args) {
			return baseFn(args)
		}

		argIfaces := extractArgValues(args)
		cacheKey, keyErr := EncodeArgsKey(keyPrefix, argIfaces...)
		if keyErr != nil {
			return baseFn(args)
		}

		ctx := r.currentContext()
		if cached, getErr := qc.Get(ctx, cacheKey); getErr == nil {
			if val, present := cached.Get(); present {
				return buildReturnValues(ft, primaryOutType, val, hasErrOut)
			}
		}

		outs := baseFn(args)
		if hasErrOut && !outs[len(outs)-1].IsNil() {
			return outs
		}

		primaryVal := outs[0]
		if isEmptyResult(primaryVal) {
			if cacheNil {
				if setErr := qc.Set(ctx, cacheKey, nilSentinel{}, entryOpts...); setErr != nil {
					r.logCacheError(ctx, "Failed to cache negative query result", setErr)
				}
			}
			return outs
		}

		if setErr := qc.Set(ctx, cacheKey, primaryVal.Interface(), entryOpts...); setErr != nil {
			r.logCacheError(ctx, "Failed to cache query result", setErr)
		}
		return outs
	}, nil
}

type nilSentinel struct{}

func (r *RepositoryCache[T, K]) wrapEvictFunc(
	field *reflect.StructField,
	fieldMeta *FieldCacheMetadata,
	baseFn func([]reflect.Value) []reflect.Value,
) (func([]reflect.Value) []reflect.Value, Error) {
	qc, err := r.queryCacheFor(fieldMeta)
	if err != nil {
		return nil, err
	}
	keyPrefix := field.Name
	if fieldMeta.Key != "" {
		keyPrefix = fieldMeta.Key
	}
	txAware := r.meta.TxAware && !fieldMeta.BypassTx
	hasErrOut := hasTrailingError(field.Type)

	return func(args []reflect.Value) []reflect.Value {
		outs := baseFn(args)
		if hasErrOut && !outs[len(outs)-1].IsNil() {
			return outs
		}
		ctx := r.currentContext()
		if fieldMeta.Mode == FieldCacheEvictAll {
			if evErr := r.txProvider.DeferOrRun(ctx, txAware, func(c context.Context) Error {
				return r.InvalidateAll(c)
			}); evErr != nil {
				r.logCacheError(ctx, "Failed to evict all repository caches", evErr)
			}
			return outs
		}

		if hasDynamicFuncArg(args) {
			return outs
		}
		cacheKey, keyErr := EncodeArgsKey(keyPrefix, extractArgValues(args)...)
		if keyErr != nil {
			return outs
		}
		if evErr := r.txProvider.DeferOrRun(ctx, txAware, func(c context.Context) Error {
			return qc.Delete(c, cacheKey)
		}); evErr != nil {
			r.logCacheError(ctx, "Failed to evict query cache entry", evErr)
		}
		return outs
	}, nil
}

func isCacheableReturnSignature(ft reflect.Type) bool {
	numOut := ft.NumOut()
	if numOut == 0 || numOut > 2 {
		return false
	}
	if numOut == 2 && !ft.Out(1).Implements(errorInterfaceType) {
		return false
	}
	out0 := ft.Out(0)
	if out0.Implements(errorInterfaceType) {
		return false
	}
	if out0.Kind() == reflect.Func || out0.Kind() == reflect.Chan {
		return false
	}
	// Bypass lazy Stream[T] return types (e.g. github.com/BeamFoundry/rays/pkg/util/stream.Stream[T]).
	if strings.Contains(out0.PkgPath(), "pkg/util/stream") || strings.HasPrefix(out0.Name(), "Stream[") {
		return false
	}
	return true
}

func hasTrailingError(ft reflect.Type) bool {
	return ft.NumOut() > 0 && ft.Out(ft.NumOut()-1).Implements(errorInterfaceType)
}

func hasDynamicFuncArg(args []reflect.Value) bool {
	for _, arg := range args {
		if !arg.IsValid() {
			continue
		}
		switch arg.Kind() {
		case reflect.Func:
			if !arg.IsNil() {
				return true
			}
		case reflect.Slice:
			if arg.Type().Elem().Kind() == reflect.Func && arg.Len() > 0 {
				return true
			}
		default:
			// Non-func arguments are eligible for key encoding.
		}
	}
	return false
}

func extractArgValues(args []reflect.Value) []any {
	out := make([]any, 0, len(args))
	for _, arg := range args {
		// Skip empty variadic func slices so foo("a") and foo("a", []Func{}...) share the same key.
		if arg.IsValid() && arg.Kind() == reflect.Slice && arg.Type().Elem().Kind() == reflect.Func && arg.Len() == 0 {
			continue
		}
		if !arg.IsValid() {
			out = append(out, nil)
			continue
		}
		out = append(out, arg.Interface())
	}
	return out
}

func isEmptyResult(rv reflect.Value) bool {
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map:
		return rv.IsNil()
	case reflect.Struct:
		// Handle rays lang.Optional[T] cleanly via its IsEmpty() method.
		if m := rv.MethodByName("IsEmpty"); m.IsValid() && m.Type().NumIn() == 0 && m.Type().NumOut() == 1 && m.Type().Out(0).Kind() == reflect.Bool {
			return m.Call(nil)[0].Bool()
		}
	default:
		// Primitive and other non-nillable kinds are non-empty.
	}
	return false
}

//nolint:revive // flag-parameter: hasErrOut selects 1-return vs 2-return reflection tuple shape
func buildReturnValues(ft, primaryType reflect.Type, val any, hasErrOut bool) []reflect.Value {
	outs := make([]reflect.Value, ft.NumOut())
	if _, isNil := val.(nilSentinel); isNil || val == nil {
		outs[0] = reflect.Zero(primaryType)
	} else {
		rv := reflect.ValueOf(val)
		if rv.Type().AssignableTo(primaryType) {
			outs[0] = rv
		} else {
			outs[0] = reflect.Zero(primaryType)
		}
	}
	if hasErrOut {
		outs[len(outs)-1] = reflect.Zero(ft.Out(len(outs) - 1))
	}
	return outs
}
