package repo

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"sync/atomic"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const (
	queryWireNil      = "\x00rq:n"
	queryWireValPfx   = "\x00rq:v:"
	queryWireOptPfx   = "\x00rq:o:"
	methodValueType   = "ValueType"
	methodSetAnyValue = "SetAnyValue"
	methodGet         = "Get"
	methodIsEmpty     = "IsEmpty"
)

var (
	errorInterfaceType = reflect.TypeFor[error]()
	reflectTypeType    = reflect.TypeFor[reflect.Type]()
	anyInterfaceType   = reflect.TypeFor[any]()
	errBypassQueryFill = NewCacheError(CacheErrorName, "skip caching query result")
)

type queryNilSentinel struct{}

type baseError = Error

type bypassQueryFillError struct {
	baseError
	outs []reflect.Value
}

type l2CapableCache interface {
	HasL2() bool
}

func cacheUsesL2(qc Cache[string, any]) bool {
	aware, ok := qc.(l2CapableCache)
	return ok && aware.HasL2()
}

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
	useWireEncoding := cacheUsesL2(qc) && !fieldMeta.L1Only && !r.meta.L1Only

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
		if ctx.Err() != nil {
			return baseFn(args)
		}

		var (
			loaderStarted  atomic.Bool
			loaderDone     = make(chan struct{})
			loaderOuts     []reflect.Value
			loaderPanicked bool
			loaderPanicVal any
		)

		cached, loadErr := qc.GetOrLoad(ctx, cacheKey, func(_ context.Context) (Optional[any], Error) {
			loaderStarted.Store(true)
			defer func() {
				if rec := recover(); rec != nil {
					loaderPanicked = true
					loaderPanicVal = rec
					close(loaderDone)
					panic(rec)
				}
				close(loaderDone)
			}()

			outs := baseFn(args)
			loaderOuts = outs
			if hasErrOut && !outs[len(outs)-1].IsNil() {
				return OptionalEmpty[any](), &bypassQueryFillError{baseError: errBypassQueryFill, outs: outs}
			}
			primaryVal := outs[0]
			if isEmptyResult(primaryVal) {
				if !cacheNil {
					return OptionalEmpty[any](), &bypassQueryFillError{baseError: errBypassQueryFill, outs: outs}
				}
				if useWireEncoding {
					return OptionalOf[any](queryWireNil), nil
				}
				return OptionalOf[any](queryNilSentinel{}), nil
			}
			if !useWireEncoding {
				// L1-only query caches keep the lossless typed Go value directly (preserving json:"-" and unexported fields).
				return OptionalOf[any](primaryVal.Interface()), nil
			}
			encodedVal, encErr := encodeQueryResult(primaryOutType, primaryVal)
			if encErr != nil {
				r.logCacheError(ctx, "Failed to encode query result for caching", encErr)
				return OptionalEmpty[any](), &bypassQueryFillError{baseError: errBypassQueryFill, outs: outs}
			}
			return OptionalOf[any](encodedVal), nil
		}, entryOpts...)

		if loadErr != nil {
			if bypass, ok := loadErr.(*bypassQueryFillError); ok {
				return bypass.outs
			}
			if loaderStarted.Load() {
				<-loaderDone
				if loaderPanicked {
					panic(loaderPanicVal)
				}
				return loaderOuts
			}
			r.logCacheError(ctx, "Failed to execute query cache lookup", loadErr)
			return baseFn(args)
		}

		if val, present := cached.Get(); present {
			if outs, matched := buildReturnValues(ft, primaryOutType, val, hasErrOut, useWireEncoding); matched {
				return outs
			}
		}
		return baseFn(args)
	}, nil
}

type resolvedEvictTarget struct {
	qc        Cache[string, any]
	keyPrefix string
	meta      FieldCacheMetadata
	all       bool
	txAware   bool
}

func (r *RepositoryCache[T, K]) wrapEvictFunc(
	field *reflect.StructField,
	fieldMeta *FieldCacheMetadata,
	baseFn func([]reflect.Value) []reflect.Value,
) (func([]reflect.Value) []reflect.Value, Error) {
	var rawTargets []FieldCacheMetadata
	if len(fieldMeta.Evicts) == 0 {
		// Preserve full field metadata (including L1Only, TTL, TTI) for inline @:"Cache{Evict/EvictAll,...}" directives.
		rawTargets = []FieldCacheMetadata{*fieldMeta}
	} else {
		rawTargets = make([]FieldCacheMetadata, len(fieldMeta.Evicts))
		for i, em := range fieldMeta.Evicts {
			mode := FieldCacheEvict
			if em.All {
				mode = FieldCacheEvictAll
			}
			rawTargets[i] = FieldCacheMetadata{
				Name:     em.Name,
				Region:   em.Region,
				Key:      em.Key,
				BypassTx: em.BypassTx,
				Mode:     mode,
			}
		}
	}

	targets := make([]resolvedEvictTarget, 0, len(rawTargets))
	for i := range rawTargets {
		targetMeta := rawTargets[i]
		qc, err := r.queryCacheFor(&targetMeta)
		if err != nil {
			return nil, err
		}
		keyPrefix := field.Name
		if targetMeta.Key != "" {
			keyPrefix = targetMeta.Key
		}
		targets = append(targets, resolvedEvictTarget{
			qc:        qc,
			keyPrefix: keyPrefix,
			meta:      targetMeta,
			all:       targetMeta.Mode == FieldCacheEvictAll,
			txAware:   r.meta.TxAware && !targetMeta.BypassTx,
		})
	}

	hasErrOut := hasTrailingError(field.Type)

	return func(args []reflect.Value) []reflect.Value {
		outs := baseFn(args)
		if hasErrOut && !outs[len(outs)-1].IsNil() {
			return outs
		}
		ctx := r.currentContext()
		var (
			argValues  []any
			argsReady  bool
			hasDynFunc = hasDynamicFuncArg(args)
		)
		for i := range targets {
			t := &targets[i]
			if t.all {
				if evErr := r.txProvider.DeferOrRun(ctx, t.txAware, func(c context.Context) Error {
					return r.InvalidateAll(c)
				}); evErr != nil {
					r.logCacheError(ctx, "Failed to evict all repository caches", evErr)
				}
				continue
			}
			if hasDynFunc {
				continue
			}
			if !argsReady {
				argValues = extractArgValues(args)
				argsReady = true
			}
			cacheKey, keyErr := EncodeArgsKey(t.keyPrefix, argValues...)
			if keyErr != nil {
				continue
			}
			targetMeta := t.meta
			targetQC := t.qc
			if evErr := r.txProvider.DeferOrRun(ctx, t.txAware, func(c context.Context) Error {
				return r.evictQueryKey(c, &targetMeta, targetQC, cacheKey)
			}); evErr != nil {
				r.logCacheError(ctx, "Failed to evict query cache entry", evErr)
			}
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
		if m := rv.MethodByName(methodIsEmpty); m.IsValid() && m.Type().NumIn() == 0 && m.Type().NumOut() == 1 && m.Type().Out(0).Kind() == reflect.Bool {
			return m.Call(nil)[0].Bool()
		}
	default:
		// Primitive and other non-nillable kinds are non-empty.
	}
	return false
}

func optionalElemType(t reflect.Type) (reflect.Type, bool) {
	if t.Kind() != reflect.Struct {
		return nil, false
	}
	vtMethod, hasVT := t.MethodByName(methodValueType)
	getMethod, hasGet := t.MethodByName(methodGet)
	setMethod, hasSet := reflect.PointerTo(t).MethodByName(methodSetAnyValue)
	if !hasVT || !hasGet || !hasSet {
		return nil, false
	}
	if vtMethod.Type.NumIn() != 1 || vtMethod.Type.NumOut() != 1 || vtMethod.Type.Out(0) != reflectTypeType {
		return nil, false
	}
	if getMethod.Type.NumIn() != 1 || getMethod.Type.NumOut() != 2 || getMethod.Type.Out(1).Kind() != reflect.Bool {
		return nil, false
	}
	if setMethod.Type.NumIn() != 2 || setMethod.Type.In(1) != anyInterfaceType ||
		setMethod.Type.NumOut() != 1 || !setMethod.Type.Out(0).Implements(errorInterfaceType) {
		return nil, false
	}
	elemType, ok := reflect.Zero(t).MethodByName(methodValueType).Call(nil)[0].Interface().(reflect.Type)
	if !ok || getMethod.Type.Out(0) != elemType {
		return nil, false
	}
	return elemType, true
}

func encodeQueryResult(primaryType reflect.Type, primaryVal reflect.Value) (string, Error) {
	if _, isOpt := optionalElemType(primaryType); isOpt {
		inner := primaryVal.MethodByName(methodGet).Call(nil)[0].Interface()
		raw, err := json.Marshal(inner)
		if err != nil {
			return "", NewCacheWrappedError(CacheCodecErrorName, err)
		}
		return queryWireOptPfx + string(raw), nil
	}
	raw, err := json.Marshal(primaryVal.Interface())
	if err != nil {
		return "", NewCacheWrappedError(CacheCodecErrorName, err)
	}
	return queryWireValPfx + string(raw), nil
}

//nolint:revive // flag-parameter: useWireEncoding distinguishes L2 wire payloads from raw lossless L1 values
func decodeQueryResult(primaryType reflect.Type, val any, useWireEncoding bool) (reflect.Value, bool) {
	if _, isNil := val.(queryNilSentinel); isNil {
		return reflect.Zero(primaryType), true
	}
	if useWireEncoding {
		if s, ok := val.(string); ok {
			if s == queryWireNil {
				return reflect.Zero(primaryType), true
			}
			if payload, isOpt := strings.CutPrefix(s, queryWireOptPfx); isOpt {
				elemType, ok := optionalElemType(primaryType)
				if !ok {
					return reflect.Value{}, false
				}
				dst := reflect.New(elemType)
				if err := json.Unmarshal([]byte(payload), dst.Interface()); err != nil {
					return reflect.Value{}, false
				}
				optPtr := reflect.New(primaryType)
				res := optPtr.MethodByName(methodSetAnyValue).Call([]reflect.Value{dst.Elem()})
				if !res[0].IsNil() {
					return reflect.Value{}, false
				}
				return optPtr.Elem(), true
			}
			if payload, isVal := strings.CutPrefix(s, queryWireValPfx); isVal {
				dst := reflect.New(primaryType)
				if err := json.Unmarshal([]byte(payload), dst.Interface()); err != nil {
					return reflect.Value{}, false
				}
				return dst.Elem(), true
			}
		}
	}
	rv := reflect.ValueOf(val)
	if rv.Type().AssignableTo(primaryType) {
		return rv, true
	}
	return reflect.Value{}, false
}

//nolint:revive // flag-parameter: hasErrOut and useWireEncoding select tuple shape and L1 vs L2 decoding
func buildReturnValues(ft, primaryType reflect.Type, val any, hasErrOut, useWireEncoding bool) ([]reflect.Value, bool) {
	decoded, ok := decodeQueryResult(primaryType, val, useWireEncoding)
	if !ok {
		return nil, false
	}
	outs := make([]reflect.Value, ft.NumOut())
	outs[0] = decoded
	if hasErrOut {
		outs[len(outs)-1] = reflect.Zero(ft.Out(len(outs) - 1))
	}
	return outs, true
}
