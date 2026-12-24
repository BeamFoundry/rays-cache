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

	FindByName    func(string) *userEntity                          `@:"Cache{ttl=1m,cacheNil=true}"`
	FindOptional  func(string) Optional[*userEntity]                `@:"Cache{name=users.opt,tti=10s,l1Only=true}"`
	ListByStatus  func(string, ...queryScope) ([]userEntity, Error) `@:"Cache{region=users.list}"`
	FindUncached  func(string) *userEntity                          `@:"CacheSkip"`
	FindSkipFlag  func(string) *userEntity                          `@:"Cache{skip=true}"`
	StreamUsers   func(string) stream.Stream[userEntity]            `@:"Cache"`
	EvictByName   func(string) Error                                `@:"CacheEvict{name=users.opt,key=FindOptional}"`
	EvictAllUsers func() Error                                      `@:"CacheEvict{all=true}"`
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
				F1 func(string) *userEntity `@:"Cache{customRegion,l1Only,cacheNil,bypassTx}"`
				F2 func(string) Error       `@:"Cache{evict}"`
				F3 func(string) Error       `@:"Cache{evictAll}"`
				F4 func(string) Error       `@:"Cache{skip}"`
				F5 func(string) Error       `@:"Cache{evict=true,evictAll=true,bypassTx=true,l1Only=true}"`
				F6 func(string) Error       `@:"CacheEvict{all,region=r1,bypassTx=true}"`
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
					f func() `@:"Cache{ttl=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{tti=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{cacheNil=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{l1Only=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{bypassTx=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{skip=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{evict=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{evictAll=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{unknown=1}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"Cache{one,two}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{all=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{bypassTx=bad}"`
				}](),
				reflect.TypeFor[struct {
					Cacheable
					f func() `@:"CacheEvict{unknown=1}"`
				}](),
			}
			for _, rt := range badRepos {
				_, err = repo.ParseRepoMetadata(rt, "")
				Expect(err).To(HaveOccurred(), "expected error for %s", rt.String())
			}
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

			// Commit applies staged cache update!
			txErr = txMgr.Transactional(func() Error {
				_, sErr := rc.Save(&userEntity{ID: 10, Name: "UpdatedAndCommitted"}, func(u *userEntity) (*userEntity, Error) {
					return u, nil
				})
				return sErr
			})
			Expect(txErr).NotTo(HaveOccurred())

			Expect(rc.FindById(10, func() Optional[*userEntity] {
				return OptionalEmpty[*userEntity]()
			}).OrElse(nil).Name).To(Equal("UpdatedAndCommitted"))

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

			// Metadata: defaultName fallback, L2 tag, empty CacheEvict, empty tokens, key option
			type l2Repo struct {
				Cacheable `L2:"redis:primary" CacheNil:"true"`
				FEvict    func(string) Error       `@:"CacheEvict"`
				FEvictTok func(string) Error       `@:"CacheEvict{,all=true}"`
				FCacheTok func(string) *userEntity `@:"Cache{,key=customK,ttl=1m}"`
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
				QWithKey  func(any) (*userEntity, Error) `@:"Cache{key=myKey,ttl=1m,tti=10s,l1Only=true}"`
				QCount    func(string) int64             `@:"Cache{name=edge.count,ttl=30s,cacheNil=true}"`
				QEvict    func(any) Error                `@:"CacheEvict{name=edge.ev,key=evK}"`
				QEvictAll func() Error                   `@:"CacheEvict{all=true}"`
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
				Tag:  reflect.StructTag(`@:"Cache{ttl=1m}"`),
			}
			_, err = rc.WrapQueryFunc(&extFieldValid, func([]reflect.Value) []reflect.Value { return nil })
			Expect(err).NotTo(HaveOccurred())

			extFieldBad := reflect.StructField{
				Name: "extBad",
				Type: reflect.TypeFor[func(string) *userEntity](),
				Tag:  reflect.StructTag(`@:"Cache{ttl=bad}"`),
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

			// Poison query cache with wrong type to exercise buildReturnValues mismatch fallback
			qCache, err := cache.GetCache[string, any](mgr, "edge.queries")
			Expect(err).NotTo(HaveOccurred())
			kPoison, err := EncodeArgsKey("QOptEmpty", "poison")
			Expect(err).NotTo(HaveOccurred())
			Expect(qCache.Set(ctx, kPoison, "wrong-type")).NotTo(HaveOccurred())
			outs = wrappedOptEmpty([]reflect.Value{reflect.ValueOf("poison")})
			Expect(outs[0].Interface().(Optional[*userEntity]).IsEmpty()).To(BeTrue())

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

			// Close only the query cache so InvalidateAll hits query-clear error while entityCache succeeds
			qcToClose, err := cache.GetCache[string, any](mgr, "edge.count")
			Expect(err).NotTo(HaveOccurred())
			Expect(qcToClose.Close()).NotTo(HaveOccurred())
			Expect(rc.InvalidateAll(ctx)).To(HaveOccurred())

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
				Tag:  reflect.StructTag(`@:"Cache{cacheNil=true}"`),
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
				Tag:  reflect.StructTag(`@:"Cache{name=closed.q}"`),
			}
			_, err = rc.WrapQueryFunc(&fNewQ, func([]reflect.Value) []reflect.Value { return nil })
			Expect(err).To(HaveOccurred())
			fNewEv := reflect.StructField{
				Name: "newEv",
				Type: reflect.TypeFor[func(string) Error](),
				Tag:  reflect.StructTag(`@:"CacheEvict{name=closed.ev}"`),
			}
			_, err = rc.WrapQueryFunc(&fNewEv, func([]reflect.Value) []reflect.Value { return nil })
			Expect(err).To(HaveOccurred())

			// CacheTransactionProvider unit edge cases
			enlistErrMgr := &errEnlistTxManager{TransactionManager: txMgr, enlistErr: boom}
			p := repo.NewCacheTransactionProvider(enlistErrMgr)
			Expect(p.Error()).To(Succeed())
			Expect(p.Commit()).NotTo(HaveOccurred()) // inactive commit is no-op
			Expect(p.Start()).NotTo(HaveOccurred())
			p.SetError(boom)
			Expect(p.Error()).To(Equal(boom))
			p.End()

			// Enlist error propagates from DeferOrRun
			Expect(txMgr.Start()).NotTo(HaveOccurred())
			Expect(p.DeferOrRun(ctx, true, func(context.Context) Error { return nil })).To(HaveOccurred())
			txMgr.End()

			// Commit returns first deferred op error
			p2 := repo.NewCacheTransactionProvider(txMgr)
			Expect(txMgr.Start()).NotTo(HaveOccurred())
			Expect(p2.DeferOrRun(ctx, true, func(context.Context) Error { return boom })).NotTo(HaveOccurred())
			Expect(p2.Commit()).To(HaveOccurred())
			txMgr.End()
		})
	})
})

type errEnlistTxManager struct {
	TransactionManager
	enlistErr Error
}

func (m *errEnlistTxManager) Enlist(_ TransactionProvider) Error { return m.enlistErr }
