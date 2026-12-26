package repo

import (
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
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
	optBypassTx         = "BypassTx"
)

var (
	//nolint:gocritic // regexpSimplify false positive on optional brace capture group matching Rays tag grammar
	reDirective   = regexp.MustCompile(`([A-Z][A-Za-z]*)(?:{([^}]*)}|)`)
	cacheableType = reflect.TypeFor[Cacheable]()
)

// FieldCacheMetadata describes the parsed `@:"Cache{...}"` / `@:"CacheSkip"` / `@:"CacheEvict{...}"` settings
// on a single repository `func` field.
type FieldCacheMetadata struct {
	Name        string
	Region      string
	Key         string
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
// marker interface and any `@:"Cache{...}"` / `@:"CacheSkip"` / `@:"CacheEvict{...}"` tags on `func` fields.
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

	var cacheableField *reflect.StructField
	for f := range repoType.Fields() {
		if f.Anonymous && f.Type.Implements(cacheableType) {
			sf := f
			cacheableField = &sf
			break
		}
	}
	if cacheableField == nil {
		return meta, nil
	}

	meta.Enabled = true
	if err := parseCacheableTag(cacheableField.Tag, &meta); err != nil {
		return RepoMetadata{}, err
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
		fieldMeta, err := ParseFieldCacheTag(&f)
		if err != nil {
			return RepoMetadata{}, err
		}
		meta.Fields[f.Name] = fieldMeta
	}

	return meta, nil
}

func parseCacheableTag(tag reflect.StructTag, meta *RepoMetadata) Error {
	if name := strings.TrimSpace(tag.Get("Name")); name != "" {
		meta.Name = name
	}
	if region := strings.TrimSpace(tag.Get("QueryRegion")); region != "" {
		meta.QueryRegion = region
	}
	if l2 := strings.TrimSpace(tag.Get("L2")); l2 != "" {
		meta.L2Provider = l2
	}
	if rawTTL := strings.TrimSpace(tag.Get("TTL")); rawTTL != "" {
		d, err := time.ParseDuration(rawTTL)
		if err != nil || d < 0 {
			return NewCacheError(CacheTagErrorName, "invalid Cacheable TTL tag", "TTL", rawTTL)
		}
		meta.TTL = d
		meta.HasTTL = true
	}
	if rawTTI := strings.TrimSpace(tag.Get("TTI")); rawTTI != "" {
		d, err := time.ParseDuration(rawTTI)
		if err != nil || d < 0 {
			return NewCacheError(CacheTagErrorName, "invalid Cacheable TTI tag", "TTI", rawTTI)
		}
		meta.TTI = d
		meta.HasTTI = true
	}
	if rawL1 := strings.TrimSpace(tag.Get("L1Only")); rawL1 != "" {
		b, err := strconv.ParseBool(rawL1)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "tag", "L1Only", "value", rawL1)
		}
		meta.L1Only = b
	}
	if rawTx := strings.TrimSpace(tag.Get("TxAware")); rawTx != "" {
		b, err := strconv.ParseBool(rawTx)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "tag", "TxAware", "value", rawTx)
		}
		meta.TxAware = b
	}
	if rawNil := strings.TrimSpace(tag.Get("CacheNil")); rawNil != "" {
		b, err := strconv.ParseBool(rawNil)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "tag", "CacheNil", "value", rawNil)
		}
		meta.CacheNil = b
	}
	if rawClone := strings.TrimSpace(tag.Get("CloneMode")); rawClone != "" {
		var cm CloneMode
		if err := cm.From(strings.ToUpper(rawClone)); err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "tag", "CloneMode", "value", rawClone)
		}
		meta.CloneMode = cm
		meta.HasClone = true
	}
	if rawSave := strings.TrimSpace(tag.Get("SaveMode")); rawSave != "" {
		var sm SaveMode
		if err := sm.From(strings.ToUpper(rawSave)); err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "tag", "SaveMode", "value", rawSave)
		}
		meta.SaveMode = sm
	}
	return nil
}

// ParseFieldCacheTag parses Rays-style `@:"Cache{Key=Value,...}"`, `@:"CacheSkip"`, and `@:"CacheEvict{...}"`
// directives from field's `@` struct tag.
func ParseFieldCacheTag(field *reflect.StructField) (FieldCacheMetadata, Error) {
	meta := FieldCacheMetadata{
		Mode: FieldCacheDefault,
	}
	raw, ok := field.Tag.Lookup("@")
	if !ok {
		return meta, nil
	}

	for _, idx := range reDirective.FindAllStringSubmatchIndex(raw, -1) {
		name := raw[idx[2]:idx[3]]
		known := strings.EqualFold(name, directiveCacheSkip) ||
			strings.EqualFold(name, directiveCacheEvict) ||
			strings.EqualFold(name, directiveCache)
		if !known {
			continue
		}
		if idx[4] == -1 && idx[1] < len(raw) && raw[idx[1]] == '{' {
			return FieldCacheMetadata{}, NewCacheError(
				CacheTagErrorName,
				"unclosed brace in cache tag directive",
				"directive", name,
				"tag", raw,
			)
		}
		body := ""
		if idx[4] != -1 {
			body = strings.TrimSpace(raw[idx[4]:idx[5]])
		}
		switch {
		case strings.EqualFold(name, directiveCacheSkip):
			meta.Mode = FieldCacheSkip
		case strings.EqualFold(name, directiveCacheEvict):
			meta.Mode = FieldCacheEvict
			if err := parseEvictOptions(body, &meta); err != nil {
				return FieldCacheMetadata{}, err
			}
		case strings.EqualFold(name, directiveCache):
			if meta.Mode == FieldCacheDefault {
				meta.Mode = FieldCacheEnabled
			}
			if err := parseCacheOptions(body, &meta); err != nil {
				return FieldCacheMetadata{}, err
			}
		}
	}
	return meta, nil
}

func parseEvictOptions(body string, meta *FieldCacheMetadata) Error {
	if body == "" {
		return nil
	}
	for token := range strings.SplitSeq(body, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		k, v, hasEq := strings.Cut(token, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !hasEq {
			switch k {
			case "All":
				meta.Mode = FieldCacheEvictAll
			case optBypassTx:
				meta.BypassTx = true
			default:
				return NewCacheError(CacheTagErrorName, "unknown CacheEvict tag flag", "flag", k)
			}
			continue
		}
		switch k {
		case "All":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return NewCacheWrappedError(CacheTagErrorName, err, "option", k, "value", v)
			}
			if b {
				meta.Mode = FieldCacheEvictAll
			}
		case "Name":
			meta.Name = v
		case "Region":
			meta.Region = v
		case "Key":
			meta.Key = v
		case optBypassTx:
			b, err := strconv.ParseBool(v)
			if err != nil {
				return NewCacheWrappedError(CacheTagErrorName, err, "option", k, "value", v)
			}
			meta.BypassTx = b
		default:
			return NewCacheError(CacheTagErrorName, "unknown CacheEvict tag option", "option", k)
		}
	}
	return nil
}

func parseCacheOptions(body string, meta *FieldCacheMetadata) Error {
	if body == "" {
		return nil
	}
	for token := range strings.SplitSeq(body, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		k, v, hasEq := strings.Cut(token, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !hasEq {
			if err := applyBareCacheToken(k, meta); err != nil {
				return err
			}
			continue
		}
		if err := applyKeyValueCacheOption(k, v, meta); err != nil {
			return err
		}
	}
	return nil
}

func applyBareCacheToken(token string, meta *FieldCacheMetadata) Error {
	switch token {
	case "Skip":
		meta.Mode = FieldCacheSkip
	case "Evict":
		meta.Mode = FieldCacheEvict
	case "EvictAll":
		meta.Mode = FieldCacheEvictAll
	case "L1Only":
		meta.L1Only = true
	case "CacheNil":
		meta.CacheNil = true
		meta.HasCacheNil = true
	case optBypassTx:
		meta.BypassTx = true
	default:
		return NewCacheError(CacheTagErrorName, "unknown Cache tag flag", "flag", token)
	}
	return nil
}

func applyKeyValueCacheOption(k, v string, meta *FieldCacheMetadata) Error {
	switch k {
	case "Name":
		meta.Name = v
	case "Region":
		meta.Region = v
	case "Key":
		meta.Key = v
	case "TTL":
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return NewCacheError(CacheTagErrorName, "invalid Cache TTL option", "value", v)
		}
		meta.TTL = d
		meta.HasTTL = true
	case "TTI":
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return NewCacheError(CacheTagErrorName, "invalid Cache TTI option", "value", v)
		}
		meta.TTI = d
		meta.HasTTI = true
	case "CacheNil":
		b, err := strconv.ParseBool(v)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "option", k, "value", v)
		}
		meta.CacheNil = b
		meta.HasCacheNil = true
	case "L1Only":
		b, err := strconv.ParseBool(v)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "option", k, "value", v)
		}
		meta.L1Only = b
	case optBypassTx:
		b, err := strconv.ParseBool(v)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "option", k, "value", v)
		}
		meta.BypassTx = b
	case "Skip":
		b, err := strconv.ParseBool(v)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "option", k, "value", v)
		}
		if b {
			meta.Mode = FieldCacheSkip
		}
	case "Evict":
		b, err := strconv.ParseBool(v)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "option", k, "value", v)
		}
		if b {
			meta.Mode = FieldCacheEvict
		}
	case "EvictAll":
		b, err := strconv.ParseBool(v)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "option", k, "value", v)
		}
		if b {
			meta.Mode = FieldCacheEvictAll
		}
	default:
		return NewCacheError(CacheTagErrorName, "unknown Cache tag option", "option", k)
	}
	return nil
}
