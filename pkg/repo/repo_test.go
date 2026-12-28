package repo_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/BeamFoundry/rays-cache/pkg/cache"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	"github.com/BeamFoundry/rays-cache/pkg/repo"
	cachetesting "github.com/BeamFoundry/rays-cache/pkg/testing"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	raystesting "github.com/BeamFoundry/rays/pkg/testing"
	"github.com/BeamFoundry/rays/pkg/tx"
	"github.com/BeamFoundry/rays/pkg/util/stream"
)

func TestRepo(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Repo Suite")
}

type userEntity struct {
	Name   string
	Status string
	ID     uint
}

type queryScope func(string) string

type plainRepo struct {
	FindByName func(string) *userEntity
}

type cachedUserRepo struct {
	Cacheable `Name:"users" QueryRegion:"users.q" TTL:"2m" TTI:"30s" L1Only:"true" TxAware:"true" CacheNil:"false" CloneMode:"AUTO"`

	FindByName    func(string) *userEntity                          `@:"Cache{TTL=1m,CacheNil=true}"`
	FindOptional  func(string) Optional[*userEntity]                `@:"Cache{Name=users.opt,TTI=10s,L1Only=true}"`
	ListByStatus  func(string, ...queryScope) ([]userEntity, Error) `@:"Cache{Region=users.list}"`
	FindUncached  func(string) *userEntity                          `@:"CacheSkip"`
	FindSkipFlag  func(string) *userEntity                          `@:"Cache{Skip=true}"`
	StreamUsers   func(string) stream.Stream[userEntity]            `@:"Cache"`
	EvictByName   func(string) Error                                `@:"CacheEvict{Name=users.opt,Key=FindOptional}"`
	EvictAllUsers func() Error                                      `@:"CacheEvict{All=true}"`
	NoTagQuery    func(string) (*userEntity, Error)
}

var _ = Describe("Repository Caching (pkg/repo)", func() {
	Describe("Metadata & @:\"Cache{...}\" Tag Parsing", func() {
		It("parses repository Cacheable tags and field @:\"Cache{...}\" directives", func() {
			meta, err := repo.ParseRepoMetadata(reflect.TypeFor[*plainRepo](), "plain")
			Expect(err).NotTo(HaveOccurred())
			Expect(meta.Enabled).To(BeFalse())

			meta, err = repo.ParseRepoMetadata(reflect.TypeFor[*cachedUserRepo](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(meta.Enabled).To(BeTrue())
			Expect(meta.Name).To(Equal("users"))
			Expect(meta.QueryRegion).To(Equal("users.q"))
			Expect(meta.TTL).To(Equal(2 * time.Minute))
			Expect(meta.TTI).To(Equal(30 * time.Second))
			Expect(meta.L1Only).To(BeTrue())
			Expect(meta.TxAware).To(BeTrue())
			Expect(meta.CloneMode).To(Equal(CloneModes.AUTO))

			Expect(meta.Fields["FindByName"].Mode).To(Equal(repo.FieldCacheEnabled))
			Expect(meta.Fields["FindByName"].TTL).To(Equal(time.Minute))
			Expect(meta.Fields["FindByName"].CacheNil).To(BeTrue())
			Expect(meta.Fields["FindUncached"].Mode).To(Equal(repo.FieldCacheSkip))
			Expect(meta.Fields["FindSkipFlag"].Mode).To(Equal(repo.FieldCacheSkip))
			Expect(meta.Fields["EvictByName"].Mode).To(Equal(repo.FieldCacheEvict))
			Expect(meta.Fields["EvictAllUsers"].Mode).To(Equal(repo.FieldCacheEvictAll))
			Expect(meta.Fields["NoTagQuery"].Mode).To(Equal(repo.FieldCacheDefault))

			// Default naming fallback when Cacheable has no Name tag
			type minimalRepo struct {
				Cacheable
				F1 func(string) *userEntity `@:"Cache{Name=customRegion,L1Only,CacheNil,BypassTx}"`
				F2 func(string) Error       `@:"Cache{Evict}"`
				F3 func(string) Error       `@:"Cache{EvictAll}"`
				F4 func(string) Error       `@:"Cache{Skip}"`
				F5 func(string) Error       `@:"Cache{Evict=true,EvictAll=true,BypassTx=true,L1Only=true}"`
				F6 func(string) Error       `@:"CacheEvict{All,Region=r1,BypassTx}"`
				F7 func(string) Error       `@:"CacheEvict{Key=k1,BypassTx=true}"`
			}
			minMeta, err := repo.ParseRepoMetadata(reflect.TypeFor[minimalRepo](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(minMeta.Name).To(Equal("minimalrepo"))
			Expect(minMeta.QueryRegion).To(Equal("minimalrepo.queries"))
			Expect(minMeta.Fields["F1"].Name).To(Equal("customRegion"))
			Expect(minMeta.Fields["F1"].L1Only).To(BeTrue())
			Expect(minMeta.Fields["F1"].CacheNil).To(BeTrue())
			Expect(minMeta.Fields["F1"].BypassTx).To(BeTrue())
			Expect(minMeta.Fields["F2"].Mode).To(Equal(repo.FieldCacheEvict))
			Expect(minMeta.Fields["F3"].Mode).To(Equal(repo.FieldCacheEvictAll))
			Expect(minMeta.Fields["F4"].Mode).To(Equal(repo.FieldCacheSkip))
			Expect(minMeta.Fields["F5"].Mode).To(Equal(repo.FieldCacheEvictAll))
			Expect(minMeta.Fields["F6"].Mode).To(Equal(repo.FieldCacheEvictAll))
		})

		It("rejects invalid repository types and malformed struct tags", func() {
			_, err := repo.ParseRepoMetadata(nil, "")
			Expect(err).To(HaveOccurred())
			_, err = repo.ParseRepoMetadata(reflect.TypeFor[int](), "")
			Expect(err).To(HaveOccurred())

			badRepos := []reflect.Type{
				reflect.TypeFor[struct {
					Cacheable `TTL:"bad"`
				}](),
				reflect.TypeFor[struct {
					Cacheable `TTI:"-1s"`
				}](),
				reflect.TypeFor[struct {
					Cacheable `L1Only:"nope"`
				}](),
				reflect.TypeFor[struct {
					Cacheable `TxAware:"nope"`
				}](),
				reflect.TypeFor[struct {
					Cacheable `CacheNil:"nope"`
				}](),
				reflect.TypeFor[struct {
					Cacheable `CloneMode:"INVALID"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{TTL=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{TTI=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{CacheNil=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{L1Only=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{BypassTx=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{Skip=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{Evict=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{EvictAll=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{unknown=1}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{ttl=1m}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{users}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{skip}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{evictAll}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{l1Only}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{All=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{BypassTx=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{unknown=1}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{all=true}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{Name}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{Region}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{Key}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{TTL=5m"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{All=true"`
				}](),
				reflect.TypeFor[struct {
					Cacheable `SaveMode:"INVALID"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{TTL=-1s}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{TTI=-1s}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{,Name=users}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheSkip{All=true}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheSkip,Cache"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheSkip,CacheEvict"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache,CacheEvict"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{Skip,Evict}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{Skip,EvictAll}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CACHESKIP"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"cacheskip"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CACHE{TTL=1m}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"cacheEvict{All=true}"`
				}](),
			}
			for _, rt := range badRepos {
				_, err = repo.ParseRepoMetadata(rt, "")
				Expect(err).To(HaveOccurred(), "expected error for %s", rt.String())
				Expect(err.Name()).To(Equal(CacheTagErrorName))
			}

			// Repositories embedding a concrete base struct (by value or pointer) inherit Cacheable metadata;
			// diamond non-Cacheable embeddings and bad tags in embedded bases are handled cleanly.
			type commonBase struct{ X int }
			type branchA struct{ commonBase }
			type branchB struct{ commonBase }
			type diamondPlainRepo struct {
				Service
				branchA
				branchB
				Helper commonBase
			}
			diamondMeta, err := repo.ParseRepoMetadata(reflect.TypeFor[diamondPlainRepo](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(diamondMeta.Enabled).To(BeFalse())

			type concreteCacheableBase struct {
				Cacheable `Name:"base-users" TTL:"4m" L1Only:"true"`
			}
			type derivedFromBaseRepo struct {
				concreteCacheableBase
				FindByEmail func(string) *userEntity `@:"Cache{TTL=1m}"`
			}
			baseMeta, err := repo.ParseRepoMetadata(reflect.TypeFor[derivedFromBaseRepo](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(baseMeta.Enabled).To(BeTrue())
			Expect(baseMeta.Name).To(Equal("base-users"))
			Expect(baseMeta.TTL).To(Equal(4 * time.Minute))
			Expect(baseMeta.L1Only).To(BeTrue())
			Expect(baseMeta.Fields["FindByEmail"].TTL).To(Equal(time.Minute))

			type derivedFromPtrBaseRepo struct {
				*concreteCacheableBase
			}
			ptrBaseMeta, err := repo.ParseRepoMetadata(reflect.TypeFor[derivedFromPtrBaseRepo](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(ptrBaseMeta.Enabled).To(BeTrue())
			Expect(ptrBaseMeta.Name).To(Equal("base-users"))

			type badConcreteBase struct {
				Cacheable `TTL:"not-a-duration"`
			}
			type derivedFromBadBaseRepo struct {
				badConcreteBase
			}
			_, err = repo.ParseRepoMetadata(reflect.TypeFor[derivedFromBadBaseRepo](), "")
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheTagErrorName))

			// Outer tags on concrete Cacheable embedding fields override inherited base settings
			// and keep distinct repositories sharing a base struct isolated.
			type sharedCacheableBase struct {
				Cacheable `TTL:"5m"`
			}
			type outerRepoA struct {
				sharedCacheableBase `Name:"users-a" L1Only:"true"`
			}
			type outerRepoB struct {
				sharedCacheableBase `Name:"users-b" TTL:"2m"`
			}
			metaA, err := repo.ParseRepoMetadata(reflect.TypeFor[outerRepoA](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(metaA.Enabled).To(BeTrue())
			Expect(metaA.Name).To(Equal("users-a"))
			Expect(metaA.QueryRegion).To(Equal("users-a.queries"))
			Expect(metaA.TTL).To(Equal(5 * time.Minute))
			Expect(metaA.L1Only).To(BeTrue())

			metaB, err := repo.ParseRepoMetadata(reflect.TypeFor[outerRepoB](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(metaB.Enabled).To(BeTrue())
			Expect(metaB.Name).To(Equal("users-b"))
			Expect(metaB.QueryRegion).To(Equal("users-b.queries"))
			Expect(metaB.TTL).To(Equal(2 * time.Minute))
			Expect(metaB.L1Only).To(BeFalse())

			type badOuterOverrideRepo struct {
				sharedCacheableBase `TTL:"nope"`
			}
			_, err = repo.ParseRepoMetadata(reflect.TypeFor[badOuterOverrideRepo](), "")
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheTagErrorName))

			// Cacheable @ shorthand syntax, repeated CacheEvict directives, ${...} placeholders, and YAML config objects
			type atShorthandRepo struct {
				Cacheable  `@:"Name=orders,TTL=2m,TTI=10s,TxAware,CacheNil,L1Only,CloneMode=DEEP_COPY,SaveMode=INVALIDATE"`
				MultiEvict func(string) Error `@:"CacheEvict{Key=FindByEmail},CacheEvict{Key=FindByRole,Region=orders.roles,BypassTx}"`
			}
			shMeta, err := repo.ParseRepoMetadata(reflect.TypeFor[atShorthandRepo](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(shMeta.Name).To(Equal("orders"))
			Expect(shMeta.TTL).To(Equal(2 * time.Minute))
			Expect(shMeta.TTI).To(Equal(10 * time.Second))
			Expect(shMeta.TxAware).To(BeTrue())
			Expect(shMeta.CacheNil).To(BeTrue())
			Expect(shMeta.L1Only).To(BeTrue())
			Expect(shMeta.CloneMode).To(Equal(CloneModes.DEEP_COPY))
			Expect(shMeta.SaveMode).To(Equal(SaveModes.INVALIDATE))
			Expect(shMeta.Fields["MultiEvict"].Mode).To(Equal(repo.FieldCacheEvict))
			Expect(shMeta.Fields["MultiEvict"].Evicts).To(HaveLen(2))
			Expect(shMeta.Fields["MultiEvict"].Evicts[0].Key).To(Equal("FindByEmail"))
			Expect(shMeta.Fields["MultiEvict"].Evicts[1].Key).To(Equal("FindByRole"))
			Expect(shMeta.Fields["MultiEvict"].Evicts[1].Region).To(Equal("orders.roles"))
			Expect(shMeta.Fields["MultiEvict"].Evicts[1].BypassTx).To(BeTrue())

			raystesting.GetContainer().Reset()
			Expect(raystesting.GetContainer().LoadConfigAt(map[string]any{
				"repo": map[string]any{
					"name": "cfg-users",
					"ttl":  "90s",
					"obj": map[string]any{
						"name":      "obj-users",
						"ttl":       "3m",
						"l1Only":    true,
						"cacheNil":  true,
						"cloneMode": "DEEP_COPY",
						"saveMode":  "UPDATE",
					},
					"method": map[string]any{
						"ttl":      "45s",
						"cacheNil": true,
					},
				},
			}, "app")).NotTo(HaveOccurred())
			Expect(raystesting.GetContainer().Initialize()).NotTo(HaveOccurred())
			defer raystesting.GetContainer().Reset()

			type placeholderRepo struct {
				Cacheable `Name:"${app.repo.name:fallback}" TTL:"${app.repo.ttl:1m}"`
				Find      func(string) *userEntity `@:"Cache${app.repo.method}{Key=ByName}"`
			}
			phMeta, err := repo.ParseRepoMetadata(reflect.TypeFor[placeholderRepo](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(phMeta.Name).To(Equal("cfg-users"))
			Expect(phMeta.TTL).To(Equal(90 * time.Second))
			Expect(phMeta.Fields["Find"].TTL).To(Equal(45 * time.Second))
			Expect(phMeta.Fields["Find"].CacheNil).To(BeTrue())
			Expect(phMeta.Fields["Find"].Key).To(Equal("ByName"))

			type configObjRepo struct {
				Cacheable `@:"${app.repo.obj}" TTI:"20s"`
			}
			objMeta, err := repo.ParseRepoMetadata(reflect.TypeFor[configObjRepo](), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(objMeta.Name).To(Equal("obj-users"))
			Expect(objMeta.TTL).To(Equal(3 * time.Minute))
			Expect(objMeta.TTI).To(Equal(20 * time.Second))
			Expect(objMeta.L1Only).To(BeTrue())
			Expect(objMeta.CacheNil).To(BeTrue())
			Expect(objMeta.CloneMode).To(Equal(CloneModes.DEEP_COPY))
			Expect(objMeta.SaveMode).To(Equal(SaveModes.UPDATE))
		})
	})

	Describe("RepositoryCache CRUD, Query Wrapping, Isolation, and Transaction Awareness", func() {
		It("caches CRUD and derived queries, clones entities, bypasses dynamic funcs/streams, and respects transactions", func() {
			clk := cachetesting.NewFakeClock(time.Time{})
			mgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, nil)
			defer func() { Expect(mgr.Close()).NotTo(HaveOccurred()) }()

			txMgr := (tx.DefaultTransactionManager{}).New()
			extractor := func(u *userEntity) (uint, bool) {
				if u == nil || u.ID == 0 {
					return 0, false
				}
				return u.ID, true
			}

			// Nil manager or non-Cacheable repo returns (nil, nil)
			rcNil, err := repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*cachedUserRepo](), nil, txMgr, extractor)
			Expect(err).NotTo(HaveOccurred())
			Expect(rcNil).To(BeNil())

			rcPlain, err := repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*plainRepo](), mgr, txMgr, extractor)
			Expect(err).NotTo(HaveOccurred())
			Expect(rcPlain).To(BeNil())

			rc, err := repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*cachedUserRepo](), mgr, txMgr, extractor)
			Expect(err).NotTo(HaveOccurred())
			Expect(rc).NotTo(BeNil())
			Expect(rc.Metadata().Name).To(Equal("users"))
			Expect(rc.Metadata().SaveMode).To(Equal(SaveModes.AUTO))
			Expect(rc.EntityCache()).NotTo(BeNil())

			// 1. Entity FindById + clone isolation
			dbCalls := 0
			u1 := rc.FindById(1, func() Optional[*userEntity] {
				dbCalls++
				return OptionalOf(&userEntity{ID: 1, Name: "Alice", Status: "ACTIVE"})
			})
			Expect(u1.IsPresent()).To(BeTrue())
			ent, _ := u1.Get()
			ent.Name = "MutatedLocally"

			u1Cached := rc.FindById(1, func() Optional[*userEntity] {
				dbCalls++
				return OptionalEmpty[*userEntity]()
			})
			Expect(dbCalls).To(Equal(1))
			Expect(u1Cached.OrElse(nil).Name).To(Equal("Alice"))

			// ExistsById hits cache without calling loader
			existsCalls := 0
			exists, err := rc.ExistsById(1, func() (bool, Error) {
				existsCalls++
				return false, nil
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(exists).To(BeTrue())
			Expect(existsCalls).To(Equal(0))

			// ExistsById miss falls through to loader
			exists, err = rc.ExistsById(99, func() (bool, Error) {
				existsCalls++
				return false, nil
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(exists).To(BeFalse())
			Expect(existsCalls).To(Equal(1))

			// 2. Derived query wrapping (findByName with cacheNil, listByStatus with dynamic func bypass, Stream bypass, CacheSkip, CacheEvict)
			repoType := reflect.TypeFor[cachedUserRepo]()

			// Nil baseFn rejected
			fByName, _ := repoType.FieldByName("FindByName")
			_, err = rc.WrapQueryFunc(&fByName, nil)
			Expect(err).To(HaveOccurred())

			findNameCalls := 0
			wrappedFindName, err := rc.WrapQueryFunc(&fByName, func(args []reflect.Value) []reflect.Value {
				findNameCalls++
				if args[0].String() == "Alice" {
					return []reflect.Value{reflect.ValueOf(&userEntity{ID: 1, Name: "Alice"})}
				}
				return []reflect.Value{reflect.Zero(reflect.TypeFor[*userEntity]())}
			})
			Expect(err).NotTo(HaveOccurred())

			// Cache hit for Alice
			out := wrappedFindName([]reflect.Value{reflect.ValueOf("Alice")})
			Expect(out[0].Interface().(*userEntity).Name).To(Equal("Alice"))
			out = wrappedFindName([]reflect.Value{reflect.ValueOf("Alice")})
			Expect(out[0].Interface().(*userEntity).Name).To(Equal("Alice"))
			Expect(findNameCalls).To(Equal(1))

			// Negative cache (cacheNil=true) for missing name
			out = wrappedFindName([]reflect.Value{reflect.ValueOf("Ghost")})
			Expect(out[0].IsNil()).To(BeTrue())
			out = wrappedFindName([]reflect.Value{reflect.ValueOf("Ghost")})
			Expect(out[0].IsNil()).To(BeTrue())
			Expect(findNameCalls).To(Equal(2))

			// ListByStatus with variadic queryScope
			fList, _ := repoType.FieldByName("ListByStatus")
			listCalls := 0
			wrappedList, err := rc.WrapQueryFunc(&fList, func(_ []reflect.Value) []reflect.Value {
				listCalls++
				return []reflect.Value{
					reflect.ValueOf([]userEntity{{ID: 1, Name: "Alice", Status: "ACTIVE"}}),
					reflect.Zero(reflect.TypeFor[Error]()),
				}
			})
			Expect(err).NotTo(HaveOccurred())

			// With 0 dynamic scopes -> cached
			emptyScopes := reflect.ValueOf([]queryScope{})
			_ = wrappedList([]reflect.Value{reflect.ValueOf("ACTIVE"), emptyScopes})
			_ = wrappedList([]reflect.Value{reflect.ValueOf("ACTIVE"), emptyScopes})
			Expect(listCalls).To(Equal(1))

			// With non-empty dynamic scopes -> bypasses cache!
			dynScopes := reflect.ValueOf([]queryScope{func(s string) string { return s }})
			_ = wrappedList([]reflect.Value{reflect.ValueOf("ACTIVE"), dynScopes})
			Expect(listCalls).To(Equal(2))

			// CacheSkip and Stream[T] bypass wrapping
			fSkip, _ := repoType.FieldByName("FindUncached")
			skipCalls := 0
			wrappedSkip, err := rc.WrapQueryFunc(&fSkip, func(_ []reflect.Value) []reflect.Value {
				skipCalls++
				return []reflect.Value{reflect.Zero(reflect.TypeFor[*userEntity]())}
			})
			Expect(err).NotTo(HaveOccurred())
			wrappedSkip([]reflect.Value{reflect.ValueOf("a")})
			wrappedSkip([]reflect.Value{reflect.ValueOf("a")})
			Expect(skipCalls).To(Equal(2))

			fStream, _ := repoType.FieldByName("StreamUsers")
			streamCalls := 0
			wrappedStream, err := rc.WrapQueryFunc(&fStream, func(_ []reflect.Value) []reflect.Value {
				streamCalls++
				return []reflect.Value{reflect.Zero(fStream.Type.Out(0))}
			})
			Expect(err).NotTo(HaveOccurred())
			wrappedStream([]reflect.Value{reflect.ValueOf("a")})
			wrappedStream([]reflect.Value{reflect.ValueOf("a")})
			Expect(streamCalls).To(Equal(2))

			// Optional[*T] query + CacheEvict
			fOpt, _ := repoType.FieldByName("FindOptional")
			optCalls := 0
			wrappedOpt, err := rc.WrapQueryFunc(&fOpt, func(args []reflect.Value) []reflect.Value {
				optCalls++
				return []reflect.Value{reflect.ValueOf(OptionalOf(&userEntity{ID: 2, Name: args[0].String()}))}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wrappedOpt([]reflect.Value{reflect.ValueOf("Bob")})
			_ = wrappedOpt([]reflect.Value{reflect.ValueOf("Bob")})
			Expect(optCalls).To(Equal(1))

			fEvict, _ := repoType.FieldByName("EvictByName")
			wrappedEvict, err := rc.WrapQueryFunc(&fEvict, func(_ []reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wrappedEvict([]reflect.Value{reflect.ValueOf("Bob")})
			_ = wrappedOpt([]reflect.Value{reflect.ValueOf("Bob")})
			Expect(optCalls).To(Equal(2))

			// Repeated @:"CacheEvict{...},CacheEvict{...}" evicts every target on a single call
			fMultiEvict := reflect.StructField{
				Name: "EvictNameAndOpt",
				Type: reflect.TypeFor[func(string) Error](),
				Tag:  reflect.StructTag(`@:"CacheEvict{Key=FindByName},CacheEvict{Name=users.opt,Key=FindOptional}"`),
			}
			wrappedMultiEvict, err := rc.WrapQueryFunc(&fMultiEvict, func(_ []reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())
			// Warm both FindByName("Bob") and FindOptional("Bob")
			_ = wrappedFindName([]reflect.Value{reflect.ValueOf("Bob")})
			prevFindCalls := findNameCalls
			_ = wrappedMultiEvict([]reflect.Value{reflect.ValueOf("Bob")})
			_ = wrappedFindName([]reflect.Value{reflect.ValueOf("Bob")})
			Expect(findNameCalls).To(Equal(prevFindCalls + 1))
			_ = wrappedOpt([]reflect.Value{reflect.ValueOf("Bob")})
			Expect(optCalls).To(Equal(3))

			// Inline @:"Cache{Evict=true,Name=users.opt,Key=FindOptional}" uses single-target eviction fallback
			fInlineEvict := reflect.StructField{
				Name: "InlineEvictOpt",
				Type: reflect.TypeFor[func(string) Error](),
				Tag:  reflect.StructTag(`@:"Cache{Evict,Name=users.opt,Key=FindOptional}"`),
			}
			wrappedInlineEvict, err := rc.WrapQueryFunc(&fInlineEvict, func(_ []reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wrappedInlineEvict([]reflect.Value{reflect.ValueOf("Bob")})
			_ = wrappedOpt([]reflect.Value{reflect.ValueOf("Bob")})
			Expect(optCalls).To(Equal(4))

			// CacheEvict{all=true}
			fEvictAll, _ := repoType.FieldByName("EvictAllUsers")
			wrappedEvictAll, err := rc.WrapQueryFunc(&fEvictAll, func(_ []reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wrappedEvictAll(nil)

			// 3. Save / SaveAll / Delete / DeleteById update entity cache & invalidate queries
			_, err = rc.Save(&userEntity{ID: 1, Name: "AliceV2"}, func(u *userEntity) (*userEntity, Error) {
				return u, nil
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(rc.FindById(1, func() Optional[*userEntity] {
				Fail("should hit entity cache after Save")
				return OptionalEmpty[*userEntity]()
			}).OrElse(nil).Name).To(Equal("AliceV2"))

			// Save error does not touch cache
			_, err = rc.Save(&userEntity{ID: 1, Name: "Bad"}, func(_ *userEntity) (*userEntity, Error) {
				return nil, NewCacheError(CacheErrorName, "db fail")
			})
			Expect(err).To(HaveOccurred())

			_, err = rc.SaveAll([]*userEntity{{ID: 2, Name: "BobV2"}, nil}, func(list []*userEntity) ([]*userEntity, Error) {
				return list, nil
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(rc.FindById(2, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).OrElse(nil).Name).To(Equal("BobV2"))

			Expect(rc.Delete(&userEntity{ID: 2}, func(_ *userEntity) Error { return nil })).NotTo(HaveOccurred())
			Expect(rc.Delete(&userEntity{}, func(_ *userEntity) Error { return nil })).NotTo(HaveOccurred()) // missing ID triggers InvalidateAll
			Expect(rc.DeleteById(1, func(_ uint) Error { return nil })).NotTo(HaveOccurred())

			// 4. Transaction Awareness: reads bypass during tx; writes defer until Commit and discard on Rollback!
			_, err = rc.Save(&userEntity{ID: 10, Name: "Committed"}, func(u *userEntity) (*userEntity, Error) { return u, nil })
			Expect(err).NotTo(HaveOccurred())

			// Rollback discards staged cache update
			txErr := txMgr.Transactional(func() Error {
				// Read inside tx bypasses shared cache
				readCalls := 0
				res := rc.FindById(10, func() Optional[*userEntity] {
					readCalls++
					return OptionalOf(&userEntity{ID: 10, Name: "InTxDB"})
				})
				Expect(readCalls).To(Equal(1))
				Expect(res.OrElse(nil).Name).To(Equal("InTxDB"))

				// Save inside tx stages cache write
				_, sErr := rc.Save(&userEntity{ID: 10, Name: "RolledBack"}, func(u *userEntity) (*userEntity, Error) {
					return u, nil
				})
				Expect(sErr).NotTo(HaveOccurred())
				return NewCacheError(CacheErrorName, "force rollback")
			})
			Expect(txErr).To(HaveOccurred())

			// Cache still has "Committed", NOT "RolledBack"!
			Expect(rc.FindById(10, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).OrElse(nil).Name).To(Equal("Committed"))

			// Commit under default SaveMode:"AUTO" invalidates the entity key on AfterCommit (End)
			// rather than writing a potentially stale snapshot, so FindById reloads fresh DB state!
			txErr = txMgr.Transactional(func() Error {
				_, sErr := rc.Save(&userEntity{ID: 10, Name: "UpdatedAndCommitted"}, func(u *userEntity) (*userEntity, Error) {
					return u, nil
				})
				return sErr
			})
			Expect(txErr).NotTo(HaveOccurred())

			Expect(rc.FindById(10, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).IsEmpty()).To(BeTrue())

			// Transactional SaveAll under default SaveMode:"AUTO" also invalidates all saved IDs (ignoring nil)
			_, err = rc.Save(&userEntity{ID: 11, Name: "PreBatch"}, func(u *userEntity) (*userEntity, Error) { return u, nil })
			Expect(err).NotTo(HaveOccurred())
			txErr = txMgr.Transactional(func() Error {
				_, sErr := rc.SaveAll([]*userEntity{{ID: 11, Name: "PostBatch"}, nil}, func(list []*userEntity) ([]*userEntity, Error) {
					return list, nil
				})
				return sErr
			})
			Expect(txErr).NotTo(HaveOccurred())
			Expect(rc.FindById(11, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).IsEmpty()).To(BeTrue())

			// Explicit SaveMode:"INVALIDATE" invalidates entity keys even on non-transactional Save/SaveAll
			type invalidateOnSaveRepo struct {
				Cacheable `Name:"invsave" SaveMode:"INVALIDATE"`
			}
			rcInv, err := repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*invalidateOnSaveRepo](), mgr, txMgr, extractor)
			Expect(err).NotTo(HaveOccurred())
			Expect(rcInv.Metadata().SaveMode).To(Equal(SaveModes.INVALIDATE))
			Expect(rcInv.FindById(20, func() Optional[*userEntity] {
				return OptionalOf(&userEntity{ID: 20, Name: "Cached20"})
			}).OrElse(nil).Name).To(Equal("Cached20"))
			_, err = rcInv.Save(&userEntity{ID: 20, Name: "Saved20"}, func(u *userEntity) (*userEntity, Error) { return u, nil })
			Expect(err).NotTo(HaveOccurred())
			Expect(rcInv.FindById(20, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).IsEmpty()).To(BeTrue())
			Expect(rcInv.FindById(21, func() Optional[*userEntity] {
				return OptionalOf(&userEntity{ID: 21, Name: "Cached21"})
			}).OrElse(nil).Name).To(Equal("Cached21"))
			_, err = rcInv.SaveAll([]*userEntity{{ID: 21, Name: "Saved21"}}, func(list []*userEntity) ([]*userEntity, Error) { return list, nil })
			Expect(err).NotTo(HaveOccurred())
			Expect(rcInv.FindById(21, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).IsEmpty()).To(BeTrue())

			// SaveMode:"INVALIDATE" with nil-only batch preserves cached entities; unextractable ID or nil extractor calls InvalidateAll
			Expect(rcInv.FindById(22, func() Optional[*userEntity] {
				return OptionalOf(&userEntity{ID: 22, Name: "Cached22"})
			}).OrElse(nil).Name).To(Equal("Cached22"))
			_, err = rcInv.SaveAll([]*userEntity{nil}, func(list []*userEntity) ([]*userEntity, Error) { return list, nil })
			Expect(err).NotTo(HaveOccurred())
			Expect(rcInv.FindById(22, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).OrElse(nil).Name).To(Equal("Cached22"))

			// Unextractable ID (ID: 0) triggers InvalidateAll
			_, err = rcInv.SaveAll([]*userEntity{{ID: 0, Name: "NoID"}}, func(list []*userEntity) ([]*userEntity, Error) { return list, nil })
			Expect(err).NotTo(HaveOccurred())
			Expect(rcInv.FindById(22, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).IsEmpty()).To(BeTrue())

			// Nil idExtractor with non-nil saved entity triggers InvalidateAll
			type invNilExtRepo struct {
				Cacheable `Name:"invnilext" SaveMode:"INVALIDATE"`
			}
			rcInvNilExt, err := repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*invNilExtRepo](), mgr, txMgr, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(rcInvNilExt.FindById(23, func() Optional[*userEntity] {
				return OptionalOf(&userEntity{ID: 23, Name: "Cached23"})
			}).OrElse(nil).Name).To(Equal("Cached23"))
			_, err = rcInvNilExt.SaveAll([]*userEntity{{ID: 23, Name: "Updated23"}}, func(list []*userEntity) ([]*userEntity, Error) { return list, nil })
			Expect(err).NotTo(HaveOccurred())
			Expect(rcInvNilExt.FindById(23, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).IsEmpty()).To(BeTrue())

			// Explicit ctx propagation via TransactionManager
			txMgr.SetContext(context.Background())
			defer txMgr.ClearContext()
			Expect(rc.InvalidateAll(context.Background())).NotTo(HaveOccurred())
		})
	})

	Describe("RepositoryCache, TxProvider, Metadata, and QueryWrap Edge Cases", func() {
		It("covers tag edge cases, tx provider errors, closed-cache fallbacks, and query signature checks", func() {
			ctx := context.Background()
			clk := cachetesting.NewFakeClock(time.Time{})

			// Metadata: defaultName fallback, L2 tag, empty CacheEvict, comma-separated annotations, key option
			type l2Repo struct {
				Cacheable `L2:"redis:primary" CacheNil:"true"`
				FEvict    func(string) Error       `@:"CacheEvict"`
				FEvictTok func(string) Error       `@:"CacheEvict{All=true}"`
				FCacheTok func(string) *userEntity `@:"Inject,Cache{Key=customK,TTL=1m}"`
			}
			mL2, err := repo.ParseRepoMetadata(reflect.TypeFor[l2Repo](), "fallbackName")
			Expect(err).NotTo(HaveOccurred())
			Expect(mL2.Name).To(Equal("fallbackName"))
			Expect(mL2.L2Provider).To(Equal("redis:primary"))
			Expect(mL2.CacheNil).To(BeTrue())
			Expect(mL2.Fields["FEvict"].Mode).To(Equal(repo.FieldCacheEvict))
			Expect(mL2.Fields["FEvictTok"].Mode).To(Equal(repo.FieldCacheEvictAll))
			Expect(mL2.Fields["FCacheTok"].Key).To(Equal("customK"))

			// NewRepositoryCache error paths: bad tag, closed manager (entity & query cache creation failures)
			type badTagRepo struct {
				Cacheable `TTL:"bad"`
			}
			mgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, raystesting.GetContainer().Logger())
			_, err = repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*badTagRepo](), mgr, nil, nil)
			Expect(err).To(HaveOccurred())

			// Pre-register incompatible query cache type to hit query GetCache failure
			_, err = cache.GetCache[int, int](mgr, "conflict.queries")
			Expect(err).NotTo(HaveOccurred())
			type conflictRepo struct {
				Cacheable `Name:"conflict"`
			}
			_, err = repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*conflictRepo](), mgr, nil, nil)
			Expect(err).To(HaveOccurred())

			// Pre-register incompatible entity cache type to hit entity GetCache failure
			_, err = cache.GetCache[string, string](mgr, "conflict2")
			Expect(err).NotTo(HaveOccurred())
			type conflictRepo2 struct {
				Cacheable `Name:"conflict2"`
			}
			_, err = repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*conflictRepo2](), mgr, nil, nil)
			Expect(err).To(HaveOccurred())

			// Pointer and anonymous struct defaultRepoCacheName + CacheNil/L2Provider/default CloneMode + nil txManager context fallback
			type anonRepo struct {
				Cacheable `L2:"redis:primary" L1Only:"true" CacheNil:"true"`
			}
			rcAnon, err := repo.NewRepositoryCache[*struct{ X int }, uint](reflect.TypeFor[*anonRepo](), mgr, nil, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(rcAnon.Metadata().Name).To(Equal("entity"))
			Expect(rcAnon.FindById(1, func() Optional[**struct{ X int }] { return OptionalEmpty[**struct{ X int }]() }).IsEmpty()).To(BeTrue())

			// Repo with live manager, then test closed-cache error handling & logging
			type edgeRepo struct {
				Cacheable `Name:"edge" L1Only:"true"`
				QWithKey  func(any) (*userEntity, Error) `@:"Cache{Key=myKey,TTL=1m,TTI=10s,L1Only=true}"`
				QCount    func(string) int64             `@:"Cache{Name=edge.count,TTL=30s,CacheNil=true}"`
				QEvict    func(any) Error                `@:"CacheEvict{Name=edge.ev,Key=evK}"`
				QEvictAll func() Error                   `@:"CacheEvict{All=true}"`
				QOptEmpty func(string) Optional[*userEntity]
				QVoid     func()
				QThree    func() (int, int, int)
				QNonErr2  func() (int, int)
				QOnlyErr  func() Error
				QFuncOut  func() func()
				QDirectFn func(func()) *userEntity
			}
			txMgr := (tx.DefaultTransactionManager{}).New()
			rc, err := repo.NewRepositoryCache[userEntity, uint](
				reflect.TypeFor[*edgeRepo](),
				mgr,
				txMgr,
				func(u *userEntity) (uint, bool) {
					if u == nil || u.ID == 0 {
						return 0, false
					}
					return u.ID, true
				},
			)
			Expect(err).NotTo(HaveOccurred())

			// ExistsById inside active tx bypasses cache
			Expect(txMgr.Transactional(func() Error {
				ok, eErr := rc.ExistsById(1, func() (bool, Error) { return true, nil })
				Expect(eErr).NotTo(HaveOccurred())
				Expect(ok).To(BeTrue())
				return nil
			})).NotTo(HaveOccurred())

			// SaveAll, Delete, DeleteById loader errors return immediately
			boom := NewCacheError(CacheErrorName, "db fail")
			_, err = rc.SaveAll([]*userEntity{{ID: 1}}, func([]*userEntity) ([]*userEntity, Error) { return nil, boom })
			Expect(err).To(HaveOccurred())
			Expect(rc.Delete(&userEntity{ID: 1}, func(*userEntity) Error { return boom })).To(HaveOccurred())
			Expect(rc.DeleteById(1, func(uint) Error { return boom })).To(HaveOccurred())

			// WrapQueryFunc on an external field not in r.meta.Fields (valid & invalid tag)
			extFieldValid := reflect.StructField{
				Name: "extQ",
				Type: reflect.TypeFor[func(string) *userEntity](),
				Tag:  reflect.StructTag(`@:"Cache{TTL=1m}"`),
			}
			_, err = rc.WrapQueryFunc(&extFieldValid, func([]reflect.Value) []reflect.Value { return nil })
			Expect(err).NotTo(HaveOccurred())

			extFieldBad := reflect.StructField{
				Name: "extBad",
				Type: reflect.TypeFor[func(string) *userEntity](),
				Tag:  reflect.StructTag(`@:"Cache{TTL=bad}"`),
			}
			_, err = rc.WrapQueryFunc(&extFieldBad, func([]reflect.Value) []reflect.Value { return nil })
			Expect(err).To(HaveOccurred())

			// Non-cacheable signatures bypass wrapping cleanly
			rtEdge := reflect.TypeFor[edgeRepo]()
			for _, name := range []string{"QVoid", "QThree", "QNonErr2", "QOnlyErr", "QFuncOut"} {
				f, _ := rtEdge.FieldByName(name)
				called := 0
				wrapped, wErr := rc.WrapQueryFunc(&f, func([]reflect.Value) []reflect.Value {
					called++
					return nil
				})
				Expect(wErr).NotTo(HaveOccurred())
				wrapped(nil)
				Expect(called).To(Equal(1))
			}

			// QWithKey: trailing error is NOT cached, unencodable arg (chan int) falls back, invalid arg handled
			fKey, _ := rtEdge.FieldByName("QWithKey")
			qKeyCalls := 0
			wrappedKey, err := rc.WrapQueryFunc(&fKey, func(_ []reflect.Value) []reflect.Value {
				qKeyCalls++
				if qKeyCalls == 1 {
					return []reflect.Value{reflect.Zero(reflect.TypeFor[*userEntity]()), reflect.ValueOf(boom)}
				}
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 5, Name: "Five"}), reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wrappedKey([]reflect.Value{reflect.ValueOf("k")})            // error -> not cached
			_ = wrappedKey([]reflect.Value{reflect.ValueOf(make(chan int))}) // unencodable -> bypassed
			_ = wrappedKey([]reflect.Value{{}})                              // invalid reflect.Value -> handled

			// QDirectFn with direct non-nil func arg bypasses cache
			fDirect, _ := rtEdge.FieldByName("QDirectFn")
			directCalls := 0
			wrappedDirect, err := rc.WrapQueryFunc(&fDirect, func([]reflect.Value) []reflect.Value {
				directCalls++
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 6})}
			})
			Expect(err).NotTo(HaveOccurred())
			wrappedDirect([]reflect.Value{reflect.ValueOf(func() {})})
			wrappedDirect([]reflect.Value{reflect.ValueOf(func() {})})
			Expect(directCalls).To(Equal(2))

			// QOptEmpty returning OptionalEmpty (and buildReturnValues with mismatched cached type)
			fOptEmpty, _ := rtEdge.FieldByName("QOptEmpty")
			wrappedOptEmpty, err := rc.WrapQueryFunc(&fOptEmpty, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.ValueOf(OptionalEmpty[*userEntity]())}
			})
			Expect(err).NotTo(HaveOccurred())
			outs := wrappedOptEmpty([]reflect.Value{reflect.ValueOf("none")})
			Expect(outs[0].Interface().(Optional[*userEntity]).IsEmpty()).To(BeTrue())

			// Poison L1-only query cache with wrong type -> treated as cache miss and falls back to baseFn!
			qCache, err := cache.GetCache[string, any](mgr, "edge.queries")
			Expect(err).NotTo(HaveOccurred())
			kPoison, err := EncodeArgsKey("QOptEmpty", "poison")
			Expect(err).NotTo(HaveOccurred())
			Expect(qCache.Set(ctx, kPoison, "wrong-type")).NotTo(HaveOccurred())
			outs = wrappedOptEmpty([]reflect.Value{reflect.ValueOf("poison")})
			Expect(outs[0].Interface().(Optional[*userEntity]).IsEmpty()).To(BeTrue())

			// L1-only string query returning a value matching a reserved wire prefix ("\x00rq:n") preserves it verbatim!
			fRawStr := reflect.StructField{
				Name: "QRawStr",
				Type: reflect.TypeFor[func(string) string](),
				Tag:  reflect.StructTag(`@:"Cache{L1Only=true}"`),
			}
			rawStrCalls := 0
			wrappedRawStr, err := rc.WrapQueryFunc(&fRawStr, func([]reflect.Value) []reflect.Value {
				rawStrCalls++
				return []reflect.Value{reflect.ValueOf("\x00rq:n")}
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(wrappedRawStr([]reflect.Value{reflect.ValueOf("sentinel")})[0].String()).To(Equal("\x00rq:n"))
			Expect(wrappedRawStr([]reflect.Value{reflect.ValueOf("sentinel")})[0].String()).To(Equal("\x00rq:n"))
			Expect(rawStrCalls).To(Equal(1))

			// Already-canceled context bypasses GetOrLoad directly to baseFn
			canceledCtx, cancelPre := context.WithCancel(ctx)
			cancelPre()
			txMgr.SetContext(canceledCtx)
			Expect(wrappedRawStr([]reflect.Value{reflect.ValueOf("pre-cancel")})[0].String()).To(Equal("\x00rq:n"))
			txMgr.ClearContext()

			// Mid-flight context cancellation waits for running loader completion without racing or double-running baseFn
			midCtx, cancelMid := context.WithCancel(ctx)
			fMid := reflect.StructField{
				Name: "QMidCancel",
				Type: reflect.TypeFor[func(string) string](),
				Tag:  reflect.StructTag(`@:"Cache{L1Only=true}"`),
			}
			midStarted := make(chan struct{})
			midRelease := make(chan struct{})
			midCalls := 0
			wrappedMid, err := rc.WrapQueryFunc(&fMid, func([]reflect.Value) []reflect.Value {
				midCalls++
				close(midStarted)
				<-midRelease
				return []reflect.Value{reflect.ValueOf("mid-result")}
			})
			Expect(err).NotTo(HaveOccurred())
			midDone := make(chan string, 1)
			go func() {
				txMgr.SetContext(midCtx)
				defer txMgr.ClearContext()
				midDone <- wrappedMid([]reflect.Value{reflect.ValueOf("k")})[0].String()
			}()
			Eventually(midStarted, time.Second).Should(BeClosed())
			cancelMid()
			close(midRelease)
			Eventually(midDone, time.Second).Should(Receive(Equal("mid-result")))
			Expect(midCalls).To(Equal(1))

			// Query panic inside WrapQueryFunc re-panics with the original panic value without rerunning baseFn
			fPanic := reflect.StructField{
				Name: "QPanic",
				Type: reflect.TypeFor[func(string) string](),
				Tag:  reflect.StructTag(`@:"Cache{L1Only=true}"`),
			}
			panicCalls := 0
			wrappedPanic, err := rc.WrapQueryFunc(&fPanic, func([]reflect.Value) []reflect.Value {
				panicCalls++
				panic("query-boom")
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(func() {
				_ = wrappedPanic([]reflect.Value{reflect.ValueOf("p1")})
			}).To(PanicWith("query-boom"))
			Expect(panicCalls).To(Equal(1))

			// Lossless L1-only query caching preserves json:"-" and unexported fields without JSON stripping
			type secretRecord struct {
				Public  string `json:"public"`
				Hidden  string `json:"-"`
				private string
			}
			fLossless := reflect.StructField{
				Name: "QLossless",
				Type: reflect.TypeFor[func(string) secretRecord](),
				Tag:  reflect.StructTag(`@:"Cache{L1Only=true}"`),
			}
			losslessCalls := 0
			wrappedLossless, err := rc.WrapQueryFunc(&fLossless, func([]reflect.Value) []reflect.Value {
				losslessCalls++
				return []reflect.Value{reflect.ValueOf(secretRecord{Public: "pub", Hidden: "secret", private: "priv"})}
			})
			Expect(err).NotTo(HaveOccurred())
			r1 := wrappedLossless([]reflect.Value{reflect.ValueOf("s1")})[0].Interface().(secretRecord)
			r2 := wrappedLossless([]reflect.Value{reflect.ValueOf("s1")})[0].Interface().(secretRecord)
			Expect(losslessCalls).To(Equal(1))
			Expect(r1).To(Equal(secretRecord{Public: "pub", Hidden: "secret", private: "priv"}))
			Expect(r2).To(Equal(r1))

			// QEvict: error return skips eviction, dynamic func skips eviction, unencodable arg skips eviction
			fEv, _ := rtEdge.FieldByName("QEvict")
			evCalls := 0
			wrappedEv, err := rc.WrapQueryFunc(&fEv, func([]reflect.Value) []reflect.Value {
				evCalls++
				if evCalls == 1 {
					return []reflect.Value{reflect.ValueOf(boom)}
				}
				return []reflect.Value{reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wrappedEv([]reflect.Value{reflect.ValueOf("a")})            // error -> skip
			_ = wrappedEv([]reflect.Value{reflect.ValueOf(func() {})})      // dynamic func -> skip
			_ = wrappedEv([]reflect.Value{reflect.ValueOf(make(chan int))}) // unencodable -> skip

			fEvAll, _ := rtEdge.FieldByName("QEvictAll")
			wrappedEvAll, err := rc.WrapQueryFunc(&fEvAll, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())

			// QCount exercises primitive return (isEmptyResult -> false) & custom named query cache with HasTTL+HasCacheNil
			fCount, _ := rtEdge.FieldByName("QCount")
			wrappedCount, err := rc.WrapQueryFunc(&fCount, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.ValueOf(int64(42))}
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(wrappedCount([]reflect.Value{reflect.ValueOf("a")})[0].Int()).To(Equal(int64(42)))

			// Close only the query cache so entityCache succeeds while InvalidateQueries fails across all mutation paths
			qcToClose, err := cache.GetCache[string, any](mgr, "edge.count")
			Expect(err).NotTo(HaveOccurred())
			Expect(qcToClose.Close()).NotTo(HaveOccurred())
			Expect(rc.InvalidateAll(ctx)).To(HaveOccurred())
			_, err = rc.Save(&userEntity{ID: 80, Name: "QFail"}, func(u *userEntity) (*userEntity, Error) { return u, nil })
			Expect(err).NotTo(HaveOccurred())
			_, err = rc.SaveAll([]*userEntity{{ID: 81}}, func(l []*userEntity) ([]*userEntity, Error) { return l, nil })
			Expect(err).NotTo(HaveOccurred())
			Expect(rc.Delete(&userEntity{ID: 80}, func(*userEntity) Error { return nil })).NotTo(HaveOccurred())
			Expect(rc.DeleteById(81, func(uint) Error { return nil })).NotTo(HaveOccurred())

			// Close manager to exercise all cache-error logging & fallback paths!
			Expect(mgr.Close()).NotTo(HaveOccurred())
			Expect(rc.FindById(1, func() Optional[*userEntity] { return OptionalOf(&userEntity{ID: 1}) }).IsPresent()).To(BeTrue())
			_, err = rc.Save(&userEntity{ID: 1, Name: "X"}, func(u *userEntity) (*userEntity, Error) { return u, nil })
			Expect(err).NotTo(HaveOccurred())
			_, err = rc.SaveAll([]*userEntity{{ID: 1}}, func(l []*userEntity) ([]*userEntity, Error) { return l, nil })
			Expect(err).NotTo(HaveOccurred())
			Expect(rc.Delete(&userEntity{ID: 1}, func(*userEntity) Error { return nil })).NotTo(HaveOccurred())
			Expect(rc.DeleteById(1, func(uint) Error { return nil })).NotTo(HaveOccurred())
			Expect(rc.InvalidateAll(ctx)).To(HaveOccurred())
			_ = wrappedKey([]reflect.Value{reflect.ValueOf("closed-set")})
			_ = wrappedEv([]reflect.Value{reflect.ValueOf("closed-ev")})
			_ = wrappedEvAll(nil)

			// Exercise closed-cache negative set logging on a cacheNil=true query
			fClosedNeg := reflect.StructField{
				Name: "ClosedNeg",
				Type: reflect.TypeFor[func(string) *userEntity](),
				Tag:  reflect.StructTag(`@:"Cache{CacheNil=true}"`),
			}
			wrappedClosedNeg, err := rc.WrapQueryFunc(&fClosedNeg, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.Zero(reflect.TypeFor[*userEntity]())}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wrappedClosedNeg([]reflect.Value{reflect.ValueOf("x")})

			// queryCacheFor / wrapEvictFunc error when creating new cache on closed manager
			fNewQ := reflect.StructField{
				Name: "newQ",
				Type: reflect.TypeFor[func(string) *userEntity](),
				Tag:  reflect.StructTag(`@:"Cache{Name=closed.q}"`),
			}
			_, err = rc.WrapQueryFunc(&fNewQ, func([]reflect.Value) []reflect.Value { return nil })
			Expect(err).To(HaveOccurred())
			fNewEv := reflect.StructField{
				Name: "newEv",
				Type: reflect.TypeFor[func(string) Error](),
				Tag:  reflect.StructTag(`@:"CacheEvict{Name=closed.ev}"`),
			}
			_, err = rc.WrapQueryFunc(&fNewEv, func([]reflect.Value) []reflect.Value { return nil })
			Expect(err).To(HaveOccurred())

			// CacheTransactionProvider unit edge cases with TransactionManager.AfterCommit
			afterCommitErrMgr := &errAfterCommitTxManager{TransactionManager: txMgr, afterCommitErr: boom}
			p := repo.NewCacheTransactionProvider(afterCommitErrMgr)

			// AfterCommit registration error propagates from DeferOrRun
			Expect(txMgr.Start()).NotTo(HaveOccurred())
			Expect(p.DeferOrRun(ctx, true, func(context.Context) Error { return nil })).To(Equal(boom))
			txMgr.End()

			// AfterCommit reports deferred op error via handler without failing DB transaction commit
			var reportedErr Error
			p2 := repo.NewCacheTransactionProvider(txMgr)
			p2.SetErrorHandler(func(_ context.Context, e Error) {
				reportedErr = e
			})
			Expect(txMgr.Transactional(func() Error {
				return p2.DeferOrRun(ctx, true, func(context.Context) Error { return boom })
			})).NotTo(HaveOccurred())
			Expect(reportedErr).To(Equal(boom))

			// Without an error handler, AfterCommit returns the error to TransactionManager's hook logger without failing commit
			pNoHandler := repo.NewCacheTransactionProvider(txMgr)
			Expect(txMgr.Transactional(func() Error {
				return pNoHandler.DeferOrRun(ctx, true, func(context.Context) Error { return boom })
			})).NotTo(HaveOccurred())

			// Multi-provider ordering: cache publication runs strictly after ALL enlisted DB providers commit & end,
			// with IsActive() == false; if a later DB provider fails to commit, cache updates are discarded.
			var events []string
			db1 := &mockDBTxProvider{name: "db1", events: &events}
			db2 := &mockDBTxProvider{name: "db2", events: &events}
			var activeDuringCacheOp bool
			pOrder := repo.NewCacheTransactionProvider(txMgr)
			Expect(txMgr.Transactional(func() Error {
				Expect(txMgr.Enlist(db1)).NotTo(HaveOccurred())
				Expect(pOrder.DeferOrRun(ctx, true, func(context.Context) Error {
					activeDuringCacheOp = txMgr.IsActive()
					events = append(events, "cache:afterCommit")
					return nil
				})).NotTo(HaveOccurred())
				Expect(txMgr.Enlist(db2)).NotTo(HaveOccurred())
				return nil
			})).NotTo(HaveOccurred())
			Expect(activeDuringCacheOp).To(BeFalse())
			Expect(events).To(Equal([]string{
				"db1:commit", "db2:commit",
				"db2:end", "db1:end",
				"cache:afterCommit",
			}))

			// If db2 fails to commit after db1 committed, queued AfterCommit cache updates MUST NOT run
			events = nil
			db2.commitErr = boom
			Expect(txMgr.Transactional(func() Error {
				Expect(txMgr.Enlist(db1)).NotTo(HaveOccurred())
				Expect(pOrder.DeferOrRun(ctx, true, func(context.Context) Error {
					events = append(events, "cache:mustNotRun")
					return nil
				})).NotTo(HaveOccurred())
				Expect(txMgr.Enlist(db2)).NotTo(HaveOccurred())
				return nil
			})).To(Equal(boom))
			Expect(events).NotTo(ContainElement("cache:mustNotRun"))

			// Post-commit cache callback uses context.WithoutCancel so request cancellation after commit
			// cannot abort cache invalidation while preserving context values (e.g. trace/request metadata).
			type reqCtxKey struct{}
			reqCtx, cancelReq := context.WithCancel(context.WithValue(context.Background(), reqCtxKey{}, "trace-123"))
			var (
				callbackCtxErr   error
				callbackVal      any
				callbackDeadline bool
			)
			Expect(txMgr.Start()).NotTo(HaveOccurred())
			Expect(pOrder.DeferOrRun(reqCtx, true, func(c context.Context) Error {
				callbackCtxErr = c.Err()
				callbackVal = c.Value(reqCtxKey{})
				_, callbackDeadline = c.Deadline()
				return nil
			})).NotTo(HaveOccurred())
			Expect(txMgr.Commit()).NotTo(HaveOccurred())
			cancelReq() // Simulate request timeout/disconnect between Commit and End
			txMgr.End()
			Expect(callbackCtxErr).NotTo(HaveOccurred())
			Expect(callbackVal).To(Equal("trace-123"))
			Expect(callbackDeadline).To(BeTrue())
		})

		It("round-trips typed L2 queries, isolates l1Only fields, captures tx snapshots, and invalidates queries on entity failure", func() {
			clk := cachetesting.NewFakeClock(time.Time{})
			l2 := cachetesting.NewFakeL2Store("l2", clk)
			eng := &fakeL2EngineForRepo{store: l2}

			defCfg := DefaultCacheConfig()
			defCfg.JanitorInterval = 0
			defCfg.L2.Provider = "fake:primary"
			defCfg.FailMode = FailModes.FAIL_CLOSED

			mgr1 := cache.NewCacheManager(
				&cache.ManagerConfig{Defaults: defCfg, InstanceID: "n1"},
				map[string]L2StoreEngine{"fake": eng},
				nil,
				OptionalEmpty[InvalidationBus](),
				clk,
				raystesting.GetContainer().Logger(),
			)
			defer func() { Expect(mgr1.Close()).NotTo(HaveOccurred()) }()
			mgr2 := cache.NewCacheManager(
				&cache.ManagerConfig{Defaults: defCfg, InstanceID: "n2"},
				map[string]L2StoreEngine{"fake": eng},
				nil,
				OptionalEmpty[InvalidationBus](),
				clk,
				raystesting.GetContainer().Logger(),
			)
			defer func() { Expect(mgr2.Close()).NotTo(HaveOccurred()) }()

			type l2QueryRepo struct {
				Cacheable `Name:"l2users" QueryRegion:"l2users.q" L2:"fake:primary" TxAware:"true" CacheNil:"true" SaveMode:"UPDATE"`
				ListUsers func(string) ([]userEntity, Error) `@:"Cache"`
				FindOpt   func(string) Optional[*userEntity] `@:"Cache"`
				LocalOnly func(string) *userEntity           `@:"Cache{L1Only=true}"`
				EvictLoc  func(string) Error                 `@:"CacheEvict{Key=LocalOnly}"`
			}
			txMgr := (tx.DefaultTransactionManager{}).New()
			extractor := func(u *userEntity) (uint, bool) {
				if u == nil || u.ID == 0 {
					return 0, false
				}
				return u.ID, true
			}

			rc1, err := repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*l2QueryRepo](), mgr1, txMgr, extractor)
			Expect(err).NotTo(HaveOccurred())
			rc2, err := repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*l2QueryRepo](), mgr2, txMgr, extractor)
			Expect(err).NotTo(HaveOccurred())

			rt := reflect.TypeFor[l2QueryRepo]()
			fList, _ := rt.FieldByName("ListUsers")
			fOpt, _ := rt.FieldByName("FindOpt")
			fLocal, _ := rt.FieldByName("LocalOnly")

			// Populate L2 via node 1
			wList1, err := rc1.WrapQueryFunc(&fList, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{
					reflect.ValueOf([]userEntity{{ID: 1, Name: "Alice", Status: "ACTIVE"}}),
					reflect.Zero(reflect.TypeFor[Error]()),
				}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wList1([]reflect.Value{reflect.ValueOf("ACTIVE")})

			wOpt1, err := rc1.WrapQueryFunc(&fOpt, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.ValueOf(OptionalOf(&userEntity{ID: 7, Name: "Seven"}))}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wOpt1([]reflect.Value{reflect.ValueOf("seven")})

			// Node 2 (cold L1) reads typed slice and Optional[*userEntity] from L2 without invoking baseFn!
			node2ListCalls := 0
			wList2, err := rc2.WrapQueryFunc(&fList, func([]reflect.Value) []reflect.Value {
				node2ListCalls++
				return []reflect.Value{reflect.Zero(reflect.TypeFor[[]userEntity]()), reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())
			resList := wList2([]reflect.Value{reflect.ValueOf("ACTIVE")})
			Expect(node2ListCalls).To(Equal(0))
			Expect(resList[0].Interface().([]userEntity)).To(Equal([]userEntity{{ID: 1, Name: "Alice", Status: "ACTIVE"}}))

			node2OptCalls := 0
			wOpt2, err := rc2.WrapQueryFunc(&fOpt, func([]reflect.Value) []reflect.Value {
				node2OptCalls++
				return []reflect.Value{reflect.ValueOf(OptionalEmpty[*userEntity]())}
			})
			Expect(err).NotTo(HaveOccurred())
			resOpt := wOpt2([]reflect.Value{reflect.ValueOf("seven")})
			Expect(node2OptCalls).To(Equal(0))
			gotOpt := resOpt[0].Interface().(Optional[*userEntity])
			Expect(gotOpt.IsPresent()).To(BeTrue())
			Expect(gotOpt.OrElse(nil).Name).To(Equal("Seven"))

			// l1Only=true field on L2-backed repo uses dedicated L1-only region and never reads L2 on L1 miss
			locCalls := 0
			wLocal1, err := rc1.WrapQueryFunc(&fLocal, func([]reflect.Value) []reflect.Value {
				locCalls++
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 9, Name: "Local"})}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wLocal1([]reflect.Value{reflect.ValueOf("loc")})
			_ = wLocal1([]reflect.Value{reflect.ValueOf("loc")})
			Expect(locCalls).To(Equal(1))

			// Keyed CacheEvict without explicit region also evicts from the implicit .l1 region!
			fEvictLoc, _ := rt.FieldByName("EvictLoc")
			wEvictLoc, err := rc1.WrapQueryFunc(&fEvictLoc, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wEvictLoc([]reflect.Value{reflect.ValueOf("loc")})
			_ = wLocal1([]reflect.Value{reflect.ValueOf("loc")})
			Expect(locCalls).To(Equal(2))

			// Stale L2 query load racing with Save/InvalidateQueries is fenced and does NOT repopulate cache
			fStaleQ := reflect.StructField{
				Name: "StaleQ",
				Type: reflect.TypeFor[func(string) *userEntity](),
				Tag:  reflect.StructTag(`@:"Cache"`),
			}
			staleEntered := make(chan struct{})
			staleProceed := make(chan struct{})
			staleCalls := 0
			wStale, err := rc1.WrapQueryFunc(&fStaleQ, func([]reflect.Value) []reflect.Value {
				staleCalls++
				if staleCalls == 1 {
					close(staleEntered)
					<-staleProceed
					return []reflect.Value{reflect.ValueOf(&userEntity{ID: 1, Name: "StaleBeforeSave"})}
				}
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 1, Name: "FreshAfterSave"})}
			})
			Expect(err).NotTo(HaveOccurred())
			staleDone := make(chan struct{})
			go func() {
				defer close(staleDone)
				_ = wStale([]reflect.Value{reflect.ValueOf("race")})
			}()
			Eventually(staleEntered, time.Second).Should(BeClosed())
			Expect(rc1.InvalidateQueries(context.Background())).NotTo(HaveOccurred())
			close(staleProceed)
			Eventually(staleDone, time.Second).Should(BeClosed())
			Expect(wStale([]reflect.Value{reflect.ValueOf("race")})[0].Interface().(*userEntity).Name).To(Equal("FreshAfterSave"))

			// L2-enabled query cache: bad wire payloads & Optional-prefix mismatches are treated as cache misses
			l2QC, err := cache.GetCache[string, any](mgr1, "l2users.q")
			Expect(err).NotTo(HaveOccurred())
			kBadOpt, err := EncodeArgsKey("FindOpt", "bad-wire")
			Expect(err).NotTo(HaveOccurred())
			for _, badWire := range []string{"\x00rq:o:{bad", "\x00rq:o:null", "\x00rq:v:{bad"} {
				Expect(l2QC.Set(context.Background(), kBadOpt, badWire)).NotTo(HaveOccurred())
				Expect(wOpt1([]reflect.Value{reflect.ValueOf("bad-wire")})[0].Interface().(Optional[*userEntity]).IsPresent()).To(BeTrue())
			}
			fL2Count := reflect.StructField{
				Name: "L2Count",
				Type: reflect.TypeFor[func(string) int64](),
				Tag:  reflect.StructTag(`@:"Cache"`),
			}
			l2CountCalls := 0
			wL2Count, err := rc1.WrapQueryFunc(&fL2Count, func([]reflect.Value) []reflect.Value {
				l2CountCalls++
				return []reflect.Value{reflect.ValueOf(int64(42))}
			})
			Expect(err).NotTo(HaveOccurred())
			kBadCount, err := EncodeArgsKey("L2Count", "opt-on-int")
			Expect(err).NotTo(HaveOccurred())
			Expect(l2QC.Set(context.Background(), kBadCount, "\x00rq:o:123")).NotTo(HaveOccurred())
			Expect(wL2Count([]reflect.Value{reflect.ValueOf("opt-on-int")})[0].Int()).To(Equal(int64(42)))
			Expect(l2CountCalls).To(Equal(1))

			// L2-enabled query cache: negative cache wire sentinel, non-JSON-marshalable struct/Optional errors,
			// and fake Optional-like structs with mismatched method signatures
			fL2Nil := reflect.StructField{
				Name: "L2Nil",
				Type: reflect.TypeFor[func(string) *userEntity](),
				Tag:  reflect.StructTag(`@:"Cache{CacheNil=true}"`),
			}
			l2NilCalls := 0
			wL2Nil, err := rc1.WrapQueryFunc(&fL2Nil, func([]reflect.Value) []reflect.Value {
				l2NilCalls++
				return []reflect.Value{reflect.Zero(reflect.TypeFor[*userEntity]())}
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(wL2Nil([]reflect.Value{reflect.ValueOf("missing")})[0].IsNil()).To(BeTrue())
			Expect(wL2Nil([]reflect.Value{reflect.ValueOf("missing")})[0].IsNil()).To(BeTrue())
			Expect(l2NilCalls).To(Equal(1))

			fUnmarsh := reflect.StructField{
				Name: "L2Unmarsh",
				Type: reflect.TypeFor[func(string) struct{ Fn func() }](),
				Tag:  reflect.StructTag(`@:"Cache"`),
			}
			wUnmarsh, err := rc1.WrapQueryFunc(&fUnmarsh, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.ValueOf(struct{ Fn func() }{Fn: func() {}})}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wUnmarsh([]reflect.Value{reflect.ValueOf("u1")})

			fUnmarshOpt := reflect.StructField{
				Name: "L2UnmarshOpt",
				Type: reflect.TypeFor[func(string) Optional[func()]](),
				Tag:  reflect.StructTag(`@:"Cache"`),
			}
			wUnmarshOpt, err := rc1.WrapQueryFunc(&fUnmarshOpt, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.ValueOf(OptionalOf(func() {}))}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wUnmarshOpt([]reflect.Value{reflect.ValueOf("u2")})

			for _, fakeOptType := range []reflect.Type{
				reflect.TypeFor[func(string) fakeOptBadVT](),
				reflect.TypeFor[func(string) fakeOptBadGet](),
				reflect.TypeFor[func(string) fakeOptBadSet](),
				reflect.TypeFor[func(string) fakeOptMismatchElem](),
			} {
				ff := reflect.StructField{Name: "FakeOpt_" + fakeOptType.Out(0).Name(), Type: fakeOptType, Tag: reflect.StructTag(`@:"Cache"`)}
				wf, wErr := rc1.WrapQueryFunc(&ff, func([]reflect.Value) []reflect.Value {
					return []reflect.Value{reflect.Zero(fakeOptType.Out(0))}
				})
				Expect(wErr).NotTo(HaveOccurred())
				_ = wf([]reflect.Value{reflect.ValueOf("k")})
			}

			beforeGets, _, _ := l2.CallCounts()
			wLocal2, err := rc2.WrapQueryFunc(&fLocal, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 9, Name: "Local2"})}
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(wLocal2([]reflect.Value{reflect.ValueOf("loc")})[0].Interface().(*userEntity).Name).To(Equal("Local2"))
			afterGets, _, _ := l2.CallCounts()
			Expect(afterGets).To(Equal(beforeGets))

			// Deferred Save/SaveAll/Delete capture snapshots & IDs before caller mutates entity before Commit
			mutUser := &userEntity{ID: 50, Name: "Original"}
			Expect(txMgr.Transactional(func() Error {
				_, sErr := rc1.Save(mutUser, func(u *userEntity) (*userEntity, Error) { return u, nil })
				Expect(sErr).NotTo(HaveOccurred())
				mutUser.ID = 999
				mutUser.Name = "MutatedAfterSave"
				return nil
			})).NotTo(HaveOccurred())
			Expect(rc1.FindById(50, func() Optional[*userEntity] { return OptionalEmpty[*userEntity]() }).OrElse(nil).Name).To(Equal("Original"))

			mutBatch := []*userEntity{{ID: 51, Name: "BatchOrig"}}
			Expect(txMgr.Transactional(func() Error {
				_, sErr := rc1.SaveAll(mutBatch, func(list []*userEntity) ([]*userEntity, Error) { return list, nil })
				Expect(sErr).NotTo(HaveOccurred())
				mutBatch[0].Name = "BatchMutated"
				mutBatch[0] = nil
				return nil
			})).NotTo(HaveOccurred())
			Expect(rc1.FindById(51, func() Optional[*userEntity] { return OptionalEmpty[*userEntity]() }).OrElse(nil).Name).To(Equal("BatchOrig"))

			delUser := &userEntity{ID: 51, Name: "BatchOrig"}
			Expect(txMgr.Transactional(func() Error {
				dErr := rc1.Delete(delUser, func(*userEntity) Error { return nil })
				Expect(dErr).NotTo(HaveOccurred())
				delUser.ID = 777
				return nil
			})).NotTo(HaveOccurred())
			Expect(rc1.FindById(51, func() Optional[*userEntity] { return OptionalEmpty[*userEntity]() }).IsEmpty()).To(BeTrue())

			// Entity L2 failure (FAIL_CLOSED) still invalidates healthy L1-only query region!
			localCalls := 0
			wLocalCheck, err := rc1.WrapQueryFunc(&fLocal, func([]reflect.Value) []reflect.Value {
				localCalls++
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 9, Name: "Fresh"})}
			})
			Expect(err).NotTo(HaveOccurred())
			l2.SetSetError(NewCacheError(CacheL2ErrorName, "l2 set down"))
			l2.SetDeleteError(NewCacheError(CacheL2ErrorName, "l2 del down"))

			_ = wLocalCheck([]reflect.Value{reflect.ValueOf("inv-test")})
			Expect(localCalls).To(Equal(1))
			_, err = rc1.Save(&userEntity{ID: 60, Name: "X"}, func(u *userEntity) (*userEntity, Error) { return u, nil })
			Expect(err).NotTo(HaveOccurred())
			_ = wLocalCheck([]reflect.Value{reflect.ValueOf("inv-test")})
			Expect(localCalls).To(Equal(2))

			_, err = rc1.SaveAll([]*userEntity{{ID: 61, Name: "Y"}}, func(l []*userEntity) ([]*userEntity, Error) { return l, nil })
			Expect(err).NotTo(HaveOccurred())
			_ = wLocalCheck([]reflect.Value{reflect.ValueOf("inv-test")})
			Expect(localCalls).To(Equal(3))

			Expect(rc1.Delete(&userEntity{ID: 60}, func(*userEntity) Error { return nil })).NotTo(HaveOccurred())
			_ = wLocalCheck([]reflect.Value{reflect.ValueOf("inv-test")})
			Expect(localCalls).To(Equal(4))

			Expect(rc1.DeleteById(61, func(uint) Error { return nil })).NotTo(HaveOccurred())
			_ = wLocalCheck([]reflect.Value{reflect.ValueOf("inv-test")})
			Expect(localCalls).To(Equal(5))

			// Deferred cache failure during tx commit logs via error handler without failing txMgr.Transactional
			Expect(txMgr.Transactional(func() Error {
				_, sErr := rc1.Save(&userEntity{ID: 62, Name: "TxL2Fail"}, func(u *userEntity) (*userEntity, Error) { return u, nil })
				return sErr
			})).NotTo(HaveOccurred())

			// SaveMode:"INVALIDATE" with FAIL_CLOSED L2 delete failure still invalidates queries (both DeleteMany error and query clear error)
			type invFailRepo struct {
				Cacheable `Name:"l2users" QueryRegion:"invfail.q" L2:"fake:primary" SaveMode:"INVALIDATE"`
				LocalInv  func(string) *userEntity `@:"Cache{L1Only=true}"`
			}
			rcInvFail, err := repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*invFailRepo](), mgr1, txMgr, extractor)
			Expect(err).NotTo(HaveOccurred())
			fLocInv, _ := reflect.TypeFor[invFailRepo]().FieldByName("LocalInv")
			invFailCalls := 0
			wLocInv, err := rcInvFail.WrapQueryFunc(&fLocInv, func([]reflect.Value) []reflect.Value {
				invFailCalls++
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 1, Name: "InvFresh"})}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wLocInv([]reflect.Value{reflect.ValueOf("k")})
			Expect(invFailCalls).To(Equal(1))
			_, err = rcInvFail.SaveAll([]*userEntity{{ID: 63, Name: "InvDelFail"}}, func(l []*userEntity) ([]*userEntity, Error) { return l, nil })
			Expect(err).NotTo(HaveOccurred())
			_ = wLocInv([]reflect.Value{reflect.ValueOf("k")})
			Expect(invFailCalls).To(Equal(2))

			// Cover afterDeleteManySnapshot query-invalidation error branch when entity delete succeeds
			l2.SetDeleteError(nil)
			invFailQC, err := cache.GetCache[string, any](mgr1, "invfail.q.l1", WithDisableL2[string, any]())
			Expect(err).NotTo(HaveOccurred())
			Expect(invFailQC.Close()).NotTo(HaveOccurred())
			_, err = rcInvFail.SaveAll([]*userEntity{{ID: 63, Name: "InvQFail"}}, func(l []*userEntity) ([]*userEntity, Error) { return l, nil })
			Expect(err).NotTo(HaveOccurred())

			// Closing only the .l1 region while default region stays open covers evictQueryKey error propagation from .l1
			l2.SetDeleteError(nil)
			l1QC, err := cache.GetCache[string, any](mgr1, "l2users.q.l1", WithDisableL2[string, any]())
			Expect(err).NotTo(HaveOccurred())
			Expect(l1QC.Close()).NotTo(HaveOccurred())
			_ = wEvictLoc([]reflect.Value{reflect.ValueOf("loc-closed-l1")})

			// Inline @:"Cache{Evict,L1Only,...}" preserves L1Only when creating a named region before the query wrapper,
			// and unnamed inline @:"Cache{Evict,L1Only,Key=...}" deletes only from the .l1 region without touching L2.
			type inlineL1EvictRepo struct {
				Cacheable       `Name:"l2inline" QueryRegion:"l2inline.q" L2:"fake:primary"`
				EvictNamedLocal func(string) Error       `@:"Cache{Evict,L1Only,Name=l2inline.local,Key=QueryNamedLocal}"`
				QueryNamedLocal func(string) *userEntity `@:"Cache{Name=l2inline.local,L1Only}"`
				QueryShared     func(string) *userEntity `@:"Cache{Key=SharedK}"`
				QueryImplicitL1 func(string) *userEntity `@:"Cache{L1Only,Key=SharedK}"`
				EvictImplicitL1 func(string) Error       `@:"Cache{Evict,L1Only,Key=SharedK}"`
			}
			l2Inline := cachetesting.NewFakeL2Store("fake:primary", clk)
			mgrInline := cache.NewCacheManager(
				&cache.ManagerConfig{},
				map[string]L2StoreEngine{"fake": &fakeL2EngineForRepo{store: l2Inline}},
				nil,
				OptionalEmpty[InvalidationBus](),
				clk,
				nil,
			)
			defer func() { Expect(mgrInline.Close()).NotTo(HaveOccurred()) }()

			rcInline, err := repo.NewRepositoryCache[userEntity, uint](reflect.TypeFor[*inlineL1EvictRepo](), mgrInline, txMgr, extractor)
			Expect(err).NotTo(HaveOccurred())

			rtInline := reflect.TypeFor[inlineL1EvictRepo]()
			// Wrap EvictNamedLocal FIRST, then QueryNamedLocal — must succeed because both use L1Only!
			fEvNamed, _ := rtInline.FieldByName("EvictNamedLocal")
			wEvNamed, err := rcInline.WrapQueryFunc(&fEvNamed, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())

			fQNamed, _ := rtInline.FieldByName("QueryNamedLocal")
			qNamedCalls := 0
			wQNamed, err := rcInline.WrapQueryFunc(&fQNamed, func(args []reflect.Value) []reflect.Value {
				qNamedCalls++
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 1, Name: args[0].String()})}
			})
			Expect(err).NotTo(HaveOccurred())
			_ = wQNamed([]reflect.Value{reflect.ValueOf("k1")})
			_ = wQNamed([]reflect.Value{reflect.ValueOf("k1")})
			Expect(qNamedCalls).To(Equal(1))
			_ = wEvNamed([]reflect.Value{reflect.ValueOf("k1")})
			_ = wQNamed([]reflect.Value{reflect.ValueOf("k1")})
			Expect(qNamedCalls).To(Equal(2))

			// Unnamed @:"Cache{Evict,L1Only,Key=SharedK}" evicts only .l1 and leaves L2-backed QueryShared intact
			fQShared, _ := rtInline.FieldByName("QueryShared")
			qSharedCalls := 0
			wQShared, err := rcInline.WrapQueryFunc(&fQShared, func(args []reflect.Value) []reflect.Value {
				qSharedCalls++
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 2, Name: args[0].String()})}
			})
			Expect(err).NotTo(HaveOccurred())
			fQImpL1, _ := rtInline.FieldByName("QueryImplicitL1")
			qImpL1Calls := 0
			wQImpL1, err := rcInline.WrapQueryFunc(&fQImpL1, func(args []reflect.Value) []reflect.Value {
				qImpL1Calls++
				return []reflect.Value{reflect.ValueOf(&userEntity{ID: 3, Name: args[0].String()})}
			})
			Expect(err).NotTo(HaveOccurred())
			fEvImpL1, _ := rtInline.FieldByName("EvictImplicitL1")
			wEvImpL1, err := rcInline.WrapQueryFunc(&fEvImpL1, func([]reflect.Value) []reflect.Value {
				return []reflect.Value{reflect.Zero(reflect.TypeFor[Error]())}
			})
			Expect(err).NotTo(HaveOccurred())

			_ = wQShared([]reflect.Value{reflect.ValueOf("s1")})
			_ = wQImpL1([]reflect.Value{reflect.ValueOf("s1")})
			Expect(qSharedCalls).To(Equal(1))
			Expect(qImpL1Calls).To(Equal(1))
			_, _, delBefore := l2Inline.CallCounts()
			_ = wEvImpL1([]reflect.Value{reflect.ValueOf("s1")})
			_, _, delAfter := l2Inline.CallCounts()
			Expect(delAfter).To(Equal(delBefore))
			_ = wQImpL1([]reflect.Value{reflect.ValueOf("s1")})
			Expect(qImpL1Calls).To(Equal(2))
			_ = wQShared([]reflect.Value{reflect.ValueOf("s1")})
			Expect(qSharedCalls).To(Equal(1))
		})
	})
})

type fakeOptBadVT struct{}

func (fakeOptBadVT) ValueType() int         { return 0 }
func (fakeOptBadVT) Get() (int, bool)       { return 0, true }
func (*fakeOptBadVT) SetAnyValue(any) Error { return nil }

type fakeOptBadGet struct{}

func (fakeOptBadGet) ValueType() reflect.Type { return reflect.TypeFor[int]() }
func (fakeOptBadGet) Get() int                { return 0 }
func (*fakeOptBadGet) SetAnyValue(any) Error  { return nil }

type fakeOptBadSet struct{}

func (fakeOptBadSet) ValueType() reflect.Type { return reflect.TypeFor[int]() }
func (fakeOptBadSet) Get() (int, bool)        { return 0, true }
func (*fakeOptBadSet) SetAnyValue(int)        {}

type fakeOptMismatchElem struct{}

func (fakeOptMismatchElem) ValueType() reflect.Type { return reflect.TypeFor[string]() }
func (fakeOptMismatchElem) Get() (int, bool)        { return 0, true }
func (*fakeOptMismatchElem) SetAnyValue(any) Error  { return nil }

type fakeL2EngineForRepo struct {
	store L2Store
}

func (e *fakeL2EngineForRepo) Store(_ string) (L2Store, Error) { return e.store, nil }

type errAfterCommitTxManager struct {
	TransactionManager
	afterCommitErr Error
}

func (m *errAfterCommitTxManager) AfterCommit(_ func() Error) Error { return m.afterCommitErr }

type mockDBTxProvider struct {
	commitErr Error
	events    *[]string
	name      string
}

func (m *mockDBTxProvider) Start() Error { return nil }
func (m *mockDBTxProvider) Commit() Error {
	if m.commitErr != nil {
		return m.commitErr
	}
	*m.events = append(*m.events, m.name+":commit")
	return nil
}
func (m *mockDBTxProvider) Rollback() Error { return nil }
func (m *mockDBTxProvider) End()            { *m.events = append(*m.events, m.name+":end") }
func (m *mockDBTxProvider) SetError(Error)  {}
func (m *mockDBTxProvider) Error() Error    { return nil }
