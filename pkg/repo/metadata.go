package repo

import (
	"reflect"
	"strings"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

// FieldCacheMode defines how a derived repository query function field interacts with caching.
type FieldCacheMode int

const (
	// FieldCacheDefault caches the field using the repository's default query cache region.
	FieldCacheDefault FieldCacheMode = iota
	// FieldCacheEnabled caches the field with explicit `@:"Cache{...}"` options.
	FieldCacheEnabled
	// FieldCacheSkip disables caching for this field (`@:"CacheSkip"` or `@:"Cache{Skip=true}"`).
	FieldCacheSkip
	// FieldCacheEvict evicts the derived key from its query cache (`@:"CacheEvict"` or `@:"Cache{Evict=true}"`).
	FieldCacheEvict
	// FieldCacheEvictAll clears the target region / entity cache (`@:"CacheEvict{All=true}"` or `@:"Cache{EvictAll=true}"`).
	FieldCacheEvictAll
)

const (
	directiveCache      = "Cache"
	directiveCacheSkip  = "CacheSkip"
	directiveCacheEvict = "CacheEvict"
)

type cacheableTagSpec struct {
	TTL         *time.Duration `config:"ttl" validate:"omitempty,gte=0"`
	TTI         *time.Duration `config:"tti" validate:"omitempty,gte=0"`
	CloneMode   *CloneMode     `config:"cloneMode"`
	SaveMode    *SaveMode      `config:"saveMode"`
	Name        string         `config:"name"`
	QueryRegion string         `config:"queryRegion"`
	L2          string         `config:"l2"`
	L1Only      bool           `config:"l1Only"`
	TxAware     bool           `config:"txAware"`
	CacheNil    bool           `config:"cacheNil"`
}

type cacheFieldTagSpec struct {
	TTL      *time.Duration `config:"ttl" validate:"omitempty,gte=0"`
	TTI      *time.Duration `config:"tti" validate:"omitempty,gte=0"`
	CacheNil *bool          `config:"cacheNil"`
	Name     string         `config:"name"`
	Region   string         `config:"region"`
	Key      string         `config:"key"`
	L1Only   bool           `config:"l1Only"`
	BypassTx bool           `config:"bypassTx"`
	Skip     bool           `config:"skip"`
	Evict    bool           `config:"evict"`
	EvictAll bool           `config:"evictAll"`
}

type cacheEvictTagSpec struct {
	Name     string `config:"name"`
	Region   string `config:"region"`
	Key      string `config:"key"`
	All      bool   `config:"all"`
	BypassTx bool   `config:"bypassTx"`
}

// FieldEvictMetadata describes a single `@:"CacheEvict{...}"` eviction target on a repository method.
type FieldEvictMetadata struct {
	Name     string
	Region   string
	Key      string
	All      bool
	BypassTx bool
}

// FieldCacheMetadata describes the parsed `@:"Cache{...}"` / `@:"CacheSkip"` / `@:"CacheEvict{...}"` settings
// on a single repository `func` field.
type FieldCacheMetadata struct {
	Name        string
	Region      string
	Key         string
	Evicts      []FieldEvictMetadata
	TTL         time.Duration
	TTI         time.Duration
	Mode        FieldCacheMode
	HasTTL      bool
	HasTTI      bool
	CacheNil    bool
	HasCacheNil bool
	L1Only      bool
	BypassTx    bool
}

// RepoMetadata holds the parsed repository-level `Cacheable` settings and per-field cache metadata.
type RepoMetadata struct {
	Fields      map[string]FieldCacheMetadata
	Name        string
	QueryRegion string
	L2Provider  string
	TTL         time.Duration
	TTI         time.Duration
	CloneMode   CloneMode
	SaveMode    SaveMode
	Enabled     bool
	HasTTL      bool
	HasTTI      bool
	L1Only      bool
	TxAware     bool
	CacheNil    bool
	HasClone    bool
}

// ParseRepoMetadata inspects repoType (struct or pointer to struct) for an embedded [Cacheable]
// marker interface and any `@:"Cache{...}"` / `@:"CacheSkip"` / `@:"CacheEvict{...}"` tags on `func` fields
// using Rays [DefaultTypeCache] declarative annotation binding (supporting `${...}` placeholders,
// direct YAML config object binding, and localized validation).
func ParseRepoMetadata(repoType reflect.Type, defaultName string) (RepoMetadata, Error) {
	if repoType == nil {
		return RepoMetadata{}, NewCacheError(CacheTagErrorName, "repository type cannot be nil")
	}
	for repoType.Kind() == reflect.Pointer {
		repoType = repoType.Elem()
	}
	if repoType.Kind() != reflect.Struct {
		return RepoMetadata{}, NewCacheError(CacheTagErrorName, "repository type must be a struct", "type", repoType.String())
	}

	meta := RepoMetadata{
		Fields:    make(map[string]FieldCacheMetadata),
		TxAware:   true,
		CloneMode: CloneModes.AUTO,
		SaveMode:  SaveModes.AUTO,
	}

	spec := cacheableTagSpec{
		TxAware: true,
	}
	present, err := bindCacheableAnnotation(repoType, &spec)
	if err != nil {
		return RepoMetadata{}, NewCacheWrappedError(CacheTagErrorName, err, "type", repoType.String())
	}
	if !present {
		return meta, nil
	}

	meta.Enabled = true
	meta.Name = strings.TrimSpace(spec.Name)
	meta.QueryRegion = strings.TrimSpace(spec.QueryRegion)
	meta.L2Provider = strings.TrimSpace(spec.L2)
	meta.L1Only = spec.L1Only
	meta.TxAware = spec.TxAware
	meta.CacheNil = spec.CacheNil
	if spec.TTL != nil {
		meta.TTL = *spec.TTL
		meta.HasTTL = true
	}
	if spec.TTI != nil {
		meta.TTI = *spec.TTI
		meta.HasTTI = true
	}
	if spec.CloneMode != nil {
		meta.CloneMode = *spec.CloneMode
		meta.HasClone = true
	}
	if spec.SaveMode != nil {
		meta.SaveMode = *spec.SaveMode
	}

	if meta.Name == "" {
		if defaultName != "" {
			meta.Name = defaultName
		} else {
			meta.Name = strings.ToLower(repoType.Name())
		}
	}
	if meta.QueryRegion == "" {
		meta.QueryRegion = meta.Name + ".queries"
	}

	for f := range repoType.Fields() {
		if f.Type.Kind() != reflect.Func {
			continue
		}
		fieldMeta, fieldErr := ParseFieldCacheTag(&f)
		if fieldErr != nil {
			return RepoMetadata{}, fieldErr
		}
		meta.Fields[f.Name] = fieldMeta
	}

	return meta, nil
}

// ParseFieldCacheTag parses Rays-style `@:"Cache{Key=Value,...}"`, `@:"CacheSkip"`, and repeated
// `@:"CacheEvict{...}"` directives from field's `@` struct tag via Rays [DefaultTypeCache.BindMember].
func ParseFieldCacheTag(field *reflect.StructField) (FieldCacheMetadata, Error) {
	meta := FieldCacheMetadata{
		Mode: FieldCacheDefault,
	}
	atTag, ok := field.Tag.Lookup("@")
	if !ok {
		return meta, nil
	}
	if caseErr := rejectCaseVariantDirectives(atTag, field.Name, directiveCache, directiveCacheSkip, directiveCacheEvict); caseErr != nil {
		return FieldCacheMetadata{}, caseErr
	}

	hasSkip, err := DefaultTypeCache.BindMember(field, directiveCacheSkip, nil)
	if err != nil {
		return FieldCacheMetadata{}, NewCacheWrappedError(CacheTagErrorName, err, "field", field.Name, "directive", directiveCacheSkip)
	}

	var cacheSpec cacheFieldTagSpec
	hasCache, err := DefaultTypeCache.BindMember(field, directiveCache, &cacheSpec)
	if err != nil {
		return FieldCacheMetadata{}, NewCacheWrappedError(CacheTagErrorName, err, "field", field.Name, "directive", directiveCache)
	}

	var evictSpecs []cacheEvictTagSpec
	hasEvict, err := DefaultTypeCache.BindMember(field, directiveCacheEvict, &evictSpecs)
	if err != nil {
		return FieldCacheMetadata{}, NewCacheWrappedError(CacheTagErrorName, err, "field", field.Name, "directive", directiveCacheEvict)
	}

	if (hasSkip && (hasCache || hasEvict)) || (hasCache && hasEvict) {
		return FieldCacheMetadata{}, NewCacheError(
			CacheTagErrorName,
			"conflicting cache tag directives on field",
			"field", field.Name,
		)
	}

	switch {
	case hasSkip:
		meta.Mode = FieldCacheSkip
	case hasEvict:
		applyEvictSpecs(evictSpecs, &meta)
	case hasCache:
		if applyErr := applyCacheFieldSpec(field.Name, &cacheSpec, &meta); applyErr != nil {
			return FieldCacheMetadata{}, applyErr
		}
	}

	return meta, nil
}

func applyEvictSpecs(specs []cacheEvictTagSpec, meta *FieldCacheMetadata) {
	meta.Mode = FieldCacheEvict
	meta.Evicts = make([]FieldEvictMetadata, len(specs))
	for i, s := range specs {
		em := FieldEvictMetadata{
			Name:     strings.TrimSpace(s.Name),
			Region:   strings.TrimSpace(s.Region),
			Key:      strings.TrimSpace(s.Key),
			All:      s.All,
			BypassTx: s.BypassTx,
		}
		meta.Evicts[i] = em
		if em.All {
			meta.Mode = FieldCacheEvictAll
		}
	}
	first := meta.Evicts[0]
	meta.Name = first.Name
	meta.Region = first.Region
	meta.Key = first.Key
	meta.BypassTx = first.BypassTx
}

func applyCacheFieldSpec(fieldName string, spec *cacheFieldTagSpec, meta *FieldCacheMetadata) Error {
	if spec.Skip && (spec.Evict || spec.EvictAll) {
		return NewCacheError(
			CacheTagErrorName,
			"conflicting Cache tag mode flags on field",
			"field", fieldName,
		)
	}
	meta.Mode = FieldCacheEnabled
	meta.Name = strings.TrimSpace(spec.Name)
	meta.Region = strings.TrimSpace(spec.Region)
	meta.Key = strings.TrimSpace(spec.Key)
	meta.L1Only = spec.L1Only
	meta.BypassTx = spec.BypassTx
	if spec.TTL != nil {
		meta.TTL = *spec.TTL
		meta.HasTTL = true
	}
	if spec.TTI != nil {
		meta.TTI = *spec.TTI
		meta.HasTTI = true
	}
	if spec.CacheNil != nil {
		meta.CacheNil = *spec.CacheNil
		meta.HasCacheNil = true
	}
	switch {
	case spec.Skip:
		meta.Mode = FieldCacheSkip
	case spec.EvictAll:
		meta.Mode = FieldCacheEvictAll
	case spec.Evict:
		meta.Mode = FieldCacheEvict
	}
	return nil
}

func bindCacheableAnnotation(repoType reflect.Type, spec *cacheableTagSpec) (bool, Error) {
	return bindCacheableRecursive(repoType, spec, map[reflect.Type]struct{}{})
}

func bindCacheableRecursive(structType reflect.Type, spec *cacheableTagSpec, visited map[reflect.Type]struct{}) (bool, Error) {
	if _, seen := visited[structType]; seen {
		return false, nil
	}
	visited[structType] = struct{}{}

	present, err := DefaultTypeCache.BindAnnotationForInterface[Cacheable](structType, spec)
	if err != nil || present {
		return present, err
	}

	for field := range structType.Fields() {
		if !field.Anonymous {
			continue
		}
		ft := field.Type
		if ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if ft.Kind() != reflect.Struct {
			continue
		}
		found, recErr := bindCacheableRecursive(ft, spec, visited)
		if recErr != nil {
			return false, recErr
		}
		if found {
			if field.Tag != "" {
				if _, bindErr := DefaultTypeCache.BindField(&field, spec); bindErr != nil {
					return false, bindErr
				}
			}
			return true, nil
		}
	}
	return false, nil
}

func rejectCaseVariantDirectives(atTag, fieldName string, expected ...string) Error {
	annos, err := ParseAtTagRaw(atTag)
	if err != nil {
		return NewCacheWrappedError(CacheTagErrorName, err, "field", fieldName)
	}
	for _, ann := range annos {
		for _, want := range expected {
			if strings.EqualFold(ann.Name, want) && ann.Name != want {
				return NewCacheError(
					CacheTagErrorName,
					"invalid cache directive casing; expected exact PascalCase directive name",
					"field", fieldName,
					"directive", ann.Name,
					"expected", want,
				)
			}
		}
	}
	return nil
}
