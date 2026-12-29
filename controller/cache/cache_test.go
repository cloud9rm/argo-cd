package cache

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilnet "k8s.io/apimachinery/pkg/util/net"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache/mocks"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/diff"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/health"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/argoproj/argo-cd/v3/common"
	"github.com/argoproj/argo-cd/v3/controller/metrics"
	"github.com/argoproj/argo-cd/v3/controller/sharding"
	"github.com/argoproj/argo-cd/v3/pkg/apis/application"
	appv1 "github.com/argoproj/argo-cd/v3/pkg/apis/application/v1alpha1"
	testutil "github.com/argoproj/argo-cd/v3/test"
	"github.com/argoproj/argo-cd/v3/util/argo/normalizers"
	dbmocks "github.com/argoproj/argo-cd/v3/util/db/mocks"
	argosettings "github.com/argoproj/argo-cd/v3/util/settings"
)

type netError string

func (n netError) Error() string   { return string(n) }
func (n netError) Timeout() bool   { return false }
func (n netError) Temporary() bool { return false }

func fixtures(ctx context.Context, data map[string]string, opts ...func(secret *corev1.Secret)) (*fake.Clientset, *argosettings.SettingsManager) {
	cm := &corev1.ConfigMap{
		Name:      common.ArgoCDConfigMapName,
		Namespace: "default",
		Labels: map[string]string{
			"app.kubernetes.io/part-of": "argocd",
		},
		Data: data,
	}
	secret := &corev1.Secret{
		Name:      common.ArgoCDSecretName,
		Namespace: "default",
		Labels: map[string]string{
			"app.kubernetes.io/part-of": "argocd",
		},
		Data: map[string][]byte{},
	}
	for i := range opts {
		opts[i](secret)
	}
	kubeClient := fake.NewClientset(cm, secret)
	settingsManager := argosettings.NewSettingsManager(ctx, kubeClient, "default")

	return kubeClient, settingsManager
}

func TestHandleModEvent_HasChanges(_ *testing.T) {
	clusterCache := &mocks.ClusterCache{}
	clusterCache.EXPECT().Invalidate(mock.Anything, mock.Anything).Return().Once()
	clusterCache.EXPECT().EnsureSynced().Return(nil).Once()
	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetApplicationControllerReplicas().Return(1)
	clustersCache := liveStateCache{
		clusters: map[string]cache.ClusterCache{
			"https://mycluster": clusterCache,
		},
		clusterSharding: sharding.NewClusterSharding(db, 0, 1, common.DefaultShardingAlgorithm),
	}

	clustersCache.handleModEvent(&appv1.Cluster{
		Server: "https://mycluster",
		Config: appv1.ClusterConfig{Username: "foo"},
	}, &appv1.Cluster{
		Server:     "https://mycluster",
		Config:     appv1.ClusterConfig{Username: "bar"},
		Namespaces: []string{"default"},
	})
}

func TestHandleModEvent_ClusterExcluded(t *testing.T) {
	t.Parallel()
	clusterCache := &mocks.ClusterCache{}
	clusterCache.EXPECT().Invalidate(mock.Anything, mock.Anything).Return().Once()
	clusterCache.EXPECT().EnsureSynced().Return(nil).Once()
	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetApplicationControllerReplicas().Return(1).Maybe()
	clustersCache := liveStateCache{
		db:          nil,
		appInformer: nil,
		onObjectUpdated: func(_ map[string]bool, _ corev1.ObjectReference) {
		},
		settingsMgr:   &argosettings.SettingsManager{},
		metricsServer: &metrics.MetricsServer{},
		// returns a shard that never process any cluster
		clusterSharding:  sharding.NewClusterSharding(db, 0, 1, common.DefaultShardingAlgorithm),
		resourceTracking: nil,
		clusters:         map[string]cache.ClusterCache{"https://mycluster": clusterCache},
		cacheSettings:    cacheSettings{},
		lock:             sync.RWMutex{},
	}

	clustersCache.handleModEvent(&appv1.Cluster{
		Server: "https://mycluster",
		Config: appv1.ClusterConfig{Username: "foo"},
	}, &appv1.Cluster{
		Server:     "https://mycluster",
		Config:     appv1.ClusterConfig{Username: "bar"},
		Namespaces: []string{"default"},
	})

	assert.Len(t, clustersCache.clusters, 1)
}

func TestHandleModEvent_ConfigError(t *testing.T) {
	t.Parallel()
	clusterCache := &mocks.ClusterCache{}
	clusterCache.EXPECT().Invalidate().Return().Once()
	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetApplicationControllerReplicas().Return(1)
	clustersCache := liveStateCache{
		clusters: map[string]cache.ClusterCache{
			"https://mycluster": clusterCache,
		},
		clusterSharding: sharding.NewClusterSharding(db, 0, 1, common.DefaultShardingAlgorithm),
	}

	clustersCache.handleModEvent(&appv1.Cluster{
		Server: "https://mycluster",
		Config: appv1.ClusterConfig{Username: "foo"},
	}, &appv1.Cluster{
		Server:     "https://mycluster",
		Config:     appv1.ClusterConfig{Username: "foo", TLSClientConfig: appv1.TLSClientConfig{CATrust: "both"}},
		Namespaces: []string{"default"},
	})

	clusterCache.AssertExpectations(t)
	assert.NotContains(t, clustersCache.clusters, "https://mycluster", "a cluster whose new config cannot be built must not keep its old connection")
}

func TestHandleModEvent_WarmsUpTheCacheOfAClusterWithoutOne(t *testing.T) {
	t.Parallel()
	serverCert, err := tls.LoadX509KeyPair("../../test/fixture/certs/argocd-test-server.crt", "../../test/fixture/certs/argocd-test-server.key")
	require.NoError(t, err)
	var reached atomic.Bool
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Store(true)
		w.WriteHeader(http.StatusNotFound)
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}}
	server.StartTLS()
	t.Cleanup(server.Close)

	cluster := &appv1.Cluster{Server: server.URL, Config: appv1.ClusterConfig{TLSClientConfig: appv1.TLSClientConfig{Insecure: true}}}
	appInformer := toolscache.NewSharedIndexInformer(&toolscache.ListWatch{}, &appv1.Application{}, 0, toolscache.Indexers{})
	require.NoError(t, appInformer.GetIndexer().Add(newAppManagingCRD("app", server.URL)))
	_, settingsMgr := fixtures(t.Context(), nil)
	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetApplicationControllerReplicas().Return(1).Maybe()
	db.EXPECT().GetCluster(mock.Anything, server.URL).Return(cluster, nil).Maybe()
	clustersCache := &liveStateCache{
		db:              db,
		appInformer:     appInformer,
		clusters:        map[string]cache.ClusterCache{},
		hosts:           map[string]*clusterHostsEntry{},
		clusterSharding: sharding.NewClusterSharding(db, 0, 1, common.DefaultShardingAlgorithm),
		settingsMgr:     settingsMgr,
		metricsServer:   &metrics.MetricsServer{},
	}

	clustersCache.handleModEvent(&appv1.Cluster{
		Server: server.URL,
		Config: appv1.ClusterConfig{TLSClientConfig: appv1.TLSClientConfig{CATrust: "both"}},
	}, cluster)

	assert.Eventually(t, reached.Load, 10*time.Second, 10*time.Millisecond, "a valid update of a cluster without a cache must warm it up")
	clustersCache.lock.RLock()
	defer clustersCache.lock.RUnlock()
	assert.Contains(t, clustersCache.clusters, server.URL)
}

func TestWarmUpClusterCacheIfHasApps_DoesNotLogClusterCredentials(t *testing.T) {
	hooks := log.StandardLogger().ReplaceHooks(make(log.LevelHooks))
	t.Cleanup(func() { log.StandardLogger().ReplaceHooks(hooks) })
	hook := logtest.NewGlobal()
	level := log.GetLevel()
	log.SetLevel(log.DebugLevel)
	t.Cleanup(func() { log.SetLevel(level) })

	clustersCache := &liveStateCache{clusters: map[string]cache.ClusterCache{}, hosts: map[string]*clusterHostsEntry{}}
	clustersCache.warmUpClusterCacheIfHasApps(&appv1.Cluster{
		Server: "https://example.com",
		Config: appv1.ClusterConfig{
			Password:        "secret-password",
			BearerToken:     "secret-token",
			TLSClientConfig: appv1.TLSClientConfig{KeyData: []byte("secret-key")},
		},
	})

	var messages []string
	for _, entry := range hook.AllEntries() {
		if entry.Level == log.DebugLevel && strings.HasPrefix(entry.Message, "Checking if ") {
			messages = append(messages, entry.Message)
		}
	}
	require.Len(t, messages, 1)
	assert.Contains(t, messages[0], "https://example.com")
	assert.NotContains(t, messages[0], "secret")
	assert.NotContains(t, messages[0], "map[")
}

func TestHandleModEvent_NoChanges(_ *testing.T) {
	clusterCache := &mocks.ClusterCache{}
	clusterCache.EXPECT().Invalidate(mock.Anything).Panic("should not invalidate").Maybe()
	clusterCache.EXPECT().EnsureSynced().Return(nil).Panic("should not re-sync").Maybe()
	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetApplicationControllerReplicas().Return(1).Maybe()
	clustersCache := liveStateCache{
		clusters: map[string]cache.ClusterCache{
			"https://mycluster": clusterCache,
		},
		clusterSharding: sharding.NewClusterSharding(db, 0, 1, common.DefaultShardingAlgorithm),
	}

	clustersCache.handleModEvent(&appv1.Cluster{
		Server: "https://mycluster",
		Config: appv1.ClusterConfig{Username: "bar"},
	}, &appv1.Cluster{
		Server: "https://mycluster",
		Config: appv1.ClusterConfig{Username: "bar"},
	})
}

// newTestAPIServer returns the URL of a local TLS server, so that cache syncs started by a test never reach the network.
func newTestAPIServer(t *testing.T) string {
	t.Helper()
	serverCert, err := tls.LoadX509KeyPair("../../test/fixture/certs/argocd-test-server.crt", "../../test/fixture/certs/argocd-test-server.key")
	require.NoError(t, err)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.URL
}

func newClusterEventTestCache(t *testing.T, replicas int) *liveStateCache {
	t.Helper()
	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetApplicationControllerReplicas().Return(replicas).Maybe()
	_, settingsMgr := fixtures(t.Context(), map[string]string{})
	return &liveStateCache{
		db:              db,
		clusters:        map[string]cache.ClusterCache{},
		hosts:           map[string]*clusterHostsEntry{},
		clusterSharding: sharding.NewClusterSharding(db, 0, replicas, common.DefaultShardingAlgorithm),
		settingsMgr:     settingsMgr,
		metricsServer:   &metrics.MetricsServer{},
	}
}

// testClusters returns two clusters registered one after the other with the same server URL.
func testClusters(server string) (oldCluster, newCluster *appv1.Cluster) {
	oldCluster = &appv1.Cluster{ID: "old-uid", Name: "old", Server: server, Config: appv1.ClusterConfig{BearerToken: "old", TLSClientConfig: appv1.TLSClientConfig{Insecure: true}}, Namespaces: []string{"old"}}
	newCluster = &appv1.Cluster{ID: "new-uid", Name: "new", Server: server, Config: appv1.ClusterConfig{BearerToken: "new", TLSClientConfig: appv1.TLSClientConfig{Insecure: true}}, Namespaces: []string{"new"}}
	return oldCluster, newCluster
}

func assertClusterCacheBuiltFrom(t *testing.T, c *liveStateCache, cluster *appv1.Cluster) {
	t.Helper()
	c.lock.RLock()
	clusterCache := c.clusters[cluster.Server]
	c.lock.RUnlock()
	require.NotNil(t, clusterCache)
	assert.Equal(t, cluster.Config.BearerToken, engineField(t, clusterCache, "config").Interface().(*rest.Config).BearerToken)
	assert.Equal(t, cluster.Namespaces, engineField(t, clusterCache, "namespaces").Interface())
}

// An app refresh resolves its destination before generating manifests and asks for the cluster cache afterwards,
// so it can pass a cluster deleted in between. That must not re-create the cache of the deleted cluster.
func TestGetCluster_DoesNotRecreateCacheOfDeletedCluster(t *testing.T) {
	t.Parallel()
	oldCluster, _ := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(oldCluster)
	c.handleDeleteEvent(oldCluster.Server, oldCluster.ID)

	_, err := c.getCluster(oldCluster)

	require.Error(t, err)
	assert.Empty(t, c.clusters)
}

// A cluster deleted and registered again with the same server URL (a re-used API server address) while a refresh
// of the deleted cluster is in flight: the cache must be built from the new registration.
func TestGetCluster_UsesClusterRegisteredAgainWithSameURL(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(oldCluster)
	c.handleDeleteEvent(oldCluster.Server, oldCluster.ID)
	c.handleAddEvent(newCluster)

	_, err := c.getCluster(oldCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// A cluster modified while a refresh holding the previous version is in flight: the cache must use the modification.
func TestGetCluster_UsesModifiedCluster(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters("https://mycluster")
	newCluster.ID, newCluster.Name = oldCluster.ID, oldCluster.Name
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(oldCluster)
	c.handleModEvent(oldCluster, newCluster)

	_, err := c.getCluster(oldCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// Caches that do not watch clusters (e.g. argocd admin app get-reconcile-results --refresh) build the cache from the
// caller's cluster.
func TestGetCluster_UsesCallerClusterWithoutClusterEvents(t *testing.T) {
	t.Parallel()
	cluster, _ := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)

	_, err := c.getCluster(cluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, cluster)
}

// The controller seeds sharding from a cluster list before the cluster watch starts, so a cluster deleted in between
// gets no delete event and a refresh can create its cache. A later add with the same server URL must replace it.
func TestHandleAddEvent_ReplacesEntryOfClusterDeletedBeforeWatchStarted(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters(newTestAPIServer(t))
	c := newClusterEventTestCache(t, 1)
	c.clusterSharding.Init(&appv1.ClusterList{Items: []appv1.Cluster{*oldCluster}}, &appv1.ApplicationList{})
	_, err := c.getCluster(oldCluster)
	require.NoError(t, err)

	c.handleAddEvent(newCluster)

	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// Same as above, but the new cluster is assigned to another shard: the entry of the previous cluster must be dropped.
func TestHandleAddEvent_DropsEntryOfClusterAssignedToAnotherShard(t *testing.T) {
	t.Parallel()
	shard0, shard1 := int64(0), int64(1)
	oldCluster, newCluster := testClusters(newTestAPIServer(t))
	oldCluster.Shard, newCluster.Shard = &shard0, &shard1
	c := newClusterEventTestCache(t, 2)
	c.clusterSharding.Init(&appv1.ClusterList{Items: []appv1.Cluster{*oldCluster}}, &appv1.ApplicationList{})
	_, err := c.getCluster(oldCluster)
	require.NoError(t, err)

	c.handleAddEvent(newCluster)

	assert.NotContains(t, c.clusters, newCluster.Server)
}

// An add event for a cluster whose cache entry was built with the same configuration must not invalidate the entry,
// e.g. when the controller starts and creates caches before the initial add events arrive.
func TestHandleAddEvent_KeepsEntryWithSameConfig(t *testing.T) {
	t.Parallel()
	cluster, _ := testClusters("https://mycluster")
	clusterCache := &mocks.ClusterCache{}
	clusterCache.EXPECT().Invalidate(mock.Anything).Panic("should not invalidate").Maybe()
	clusterCache.EXPECT().EnsureSynced().Panic("should not re-sync").Maybe()
	c := newClusterEventTestCache(t, 1)
	c.clusters[cluster.Server] = clusterCache
	c.clusterSources = map[string]*appv1.Cluster{cluster.Server: cluster.DeepCopy()}

	c.handleAddEvent(cluster)

	assert.Same(t, clusterCache, c.clusters[cluster.Server])
}

// Several secrets can declare the same server URL. Their periodic resync (modification events without changes) and
// their add events must not make the entry switch between them.
func TestClusterEvents_DuplicateServerSecretsDoNotInvalidate(t *testing.T) {
	t.Parallel()
	first, second := testClusters("https://mycluster")
	clusterCache := &mocks.ClusterCache{}
	clusterCache.EXPECT().Invalidate(mock.Anything).Panic("should not invalidate").Maybe()
	clusterCache.EXPECT().Invalidate(mock.Anything, mock.Anything).Panic("should not invalidate").Maybe()
	clusterCache.EXPECT().EnsureSynced().Panic("should not re-sync").Maybe()
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(first)
	c.clusters[first.Server] = clusterCache
	c.clusterSources = map[string]*appv1.Cluster{first.Server: first.DeepCopy()}

	c.handleAddEvent(second)
	c.handleModEvent(first, first)
	c.handleModEvent(second, second)

	assert.Same(t, clusterCache, c.clusters[first.Server])
}

// Deleting one of several secrets that declare the same server URL must not block the remaining cluster.
func TestGetCluster_DeletingOneOfDuplicateServerSecretsKeepsTheOther(t *testing.T) {
	t.Parallel()
	first, second := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(first)
	c.handleAddEvent(second)
	c.handleDeleteEvent(first.Server, first.ID)

	_, err := c.getCluster(second)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, second)
}

// The in-cluster cluster without a secret has no ID: deleting an in-cluster secret, e.g. while in-cluster is disabled,
// must not refuse it if in-cluster is enabled later. (A server other than the in-cluster address is used so that
// the test does not need an in-cluster REST config.)
func TestGetCluster_DeletedInClusterSecretDoesNotRefuseLocalCluster(t *testing.T) {
	t.Parallel()
	secretCluster := &appv1.Cluster{ID: "in-cluster-secret-uid", Server: "https://in-cluster", Config: appv1.ClusterConfig{BearerToken: "secret"}}
	localCluster := &appv1.Cluster{Server: "https://in-cluster", Config: appv1.ClusterConfig{BearerToken: "local"}}
	c := newClusterEventTestCache(t, 1)
	c.handleDeleteEvent(secretCluster.Server, secretCluster.ID)

	_, err := c.getCluster(localCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, localCluster)
}

// With in-cluster enabled, adding and deleting the in-cluster secret are delivered as modifications between the
// local cluster (without ID) and the secret: a refresh still holding the deleted secret must use the local cluster.
func TestGetCluster_UsesLocalClusterAfterInClusterSecretDeletion(t *testing.T) {
	t.Parallel()
	secretCluster := &appv1.Cluster{ID: "in-cluster-secret-uid", Server: "https://in-cluster", Config: appv1.ClusterConfig{BearerToken: "secret"}}
	localCluster := &appv1.Cluster{Server: "https://in-cluster", Config: appv1.ClusterConfig{BearerToken: "local"}}
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(localCluster)
	c.handleModEvent(localCluster, secretCluster)
	c.handleModEvent(secretCluster, localCluster)

	_, err := c.getCluster(secretCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, localCluster)
}

// A secret deleted and re-created with the same name (e.g. a name derived from the server URL) while the watch was
// interrupted is delivered as a modification to another ID: a refresh holding the previous cluster must use the new one.
func TestGetCluster_UsesClusterReplacedByModificationWithAnotherID(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(oldCluster)
	c.handleModEvent(oldCluster, newCluster)

	_, err := c.getCluster(oldCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// Delete events carry the server of the secret as stored, while clusters are keyed without a trailing slash.
func TestGetCluster_DoesNotRecreateCacheOfClusterDeletedWithTrailingSlash(t *testing.T) {
	t.Parallel()
	oldCluster, _ := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(oldCluster)
	c.handleDeleteEvent(oldCluster.Server+"/", oldCluster.ID)

	_, err := c.getCluster(oldCluster)

	require.Error(t, err)
	assert.Empty(t, c.clusters)
}

// A cluster registered with the server URL of an existing one before the latter is deleted (e.g. an orphaned secret
// removed after the new cluster was registered): a refresh still holding the deleted cluster must use the new one.
func TestGetCluster_UsesRemainingClusterWhenCallerClusterWasDeleted(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(oldCluster)
	c.handleAddEvent(newCluster)
	c.handleDeleteEvent(oldCluster.Server, oldCluster.ID)

	_, err := c.getCluster(oldCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// A delete of a secret the cache never received (e.g. one that cannot be converted to a cluster) must not affect
// another cluster with the same server URL.
func TestGetCluster_DeleteOfUnknownSecretKeepsCluster(t *testing.T) {
	t.Parallel()
	cluster, _ := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(cluster)
	c.handleDeleteEvent(cluster.Server, "unknown-uid")

	_, err := c.getCluster(cluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, cluster)
}

// Adds and deletes of other clusters with the same server URL must not refuse a cluster that still exists.
func TestGetCluster_DeletesOfOtherClustersWithSameURLKeepCluster(t *testing.T) {
	t.Parallel()
	first, second := testClusters("https://mycluster")
	third := second.DeepCopy()
	third.ID, third.Name = "third-uid", "third"
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(first)
	c.handleAddEvent(second)
	c.handleDeleteEvent(second.Server, second.ID)
	c.handleAddEvent(third)
	c.handleDeleteEvent(third.Server, third.ID)

	_, err := c.getCluster(first)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, first)
}

// A refresh can resolve a newly registered cluster before its add event reaches the cache: without events for its
// server, it is used as passed.
func TestGetCluster_UsesCallerClusterNotSeenYet(t *testing.T) {
	t.Parallel()
	otherCluster, _ := testClusters("https://other")
	_, newCluster := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(otherCluster)

	_, err := c.getCluster(newCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// A cluster deleted after sharding was seeded but before the cluster watch listed clusters gets no event. A refresh
// still holding it after another cluster was added with the same server URL must not build the cache from it.
func TestGetCluster_DoesNotBuildCacheFromClusterNotSeenWhenAnotherExists(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.clusterSharding.Init(&appv1.ClusterList{Items: []appv1.Cluster{*oldCluster}}, &appv1.ApplicationList{})
	c.handleAddEvent(newCluster)

	_, err := c.getCluster(oldCluster)

	require.Error(t, err)
	assert.Empty(t, c.clusters)

	_, err = c.getCluster(newCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// A new cluster resolved before the cluster watch delivers it while a previous cluster with the same server URL still
// exists for the watch (its deletion not seen yet, or a second secret for the server): the cache must be built from
// neither until the watch delivers the new cluster.
func TestGetCluster_WaitsForNewClusterWhenAnotherWithSameURLExists(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(oldCluster)

	_, err := c.getCluster(newCluster)

	require.Error(t, err)
	assert.Empty(t, c.clusters)

	c.handleAddEvent(newCluster)
	_, err = c.getCluster(newCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// When getCluster refused a cluster not delivered by the watch yet, its apps must be refreshed once it is delivered,
// instead of waiting for the next reconciliation.
func TestHandleAddEvent_RefreshesAppsOfClusterNotKnownBefore(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters(newTestAPIServer(t))
	appInformer := toolscache.NewSharedIndexInformer(&toolscache.ListWatch{}, &appv1.Application{}, 0, toolscache.Indexers{})
	require.NoError(t, appInformer.GetIndexer().Add(newAppManagingCRD("app", newCluster.Server)))
	refreshed := make(chan map[string]bool, 1)
	c := newClusterEventTestCache(t, 1)
	c.db.(*dbmocks.ArgoDB).EXPECT().GetCluster(mock.Anything, newCluster.Server).Return(newCluster, nil).Maybe()
	c.onObjectUpdated = func(apps map[string]bool, _ corev1.ObjectReference) {
		refreshed <- apps
	}
	c.handleAddEvent(oldCluster)
	c.appInformer = appInformer
	_, err := c.getCluster(newCluster)
	require.Error(t, err)

	c.handleAddEvent(newCluster)

	select {
	case apps := <-refreshed:
		assert.Equal(t, map[string]bool{"argocd/app": true}, apps)
	case <-time.After(10 * time.Second):
		t.Fatal("the apps of the cluster were not refreshed")
	}
}

// A refused cluster can also be one deleted without the watch seeing it: its apps must be refreshed when its deletion
// is delivered.
func TestHandleDeleteEvent_RefreshesAppsOfClusterNotKnownBefore(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters(newTestAPIServer(t))
	appInformer := toolscache.NewSharedIndexInformer(&toolscache.ListWatch{}, &appv1.Application{}, 0, toolscache.Indexers{})
	require.NoError(t, appInformer.GetIndexer().Add(newAppManagingCRD("app", newCluster.Server)))
	refreshed := make(chan map[string]bool, 1)
	c := newClusterEventTestCache(t, 1)
	c.db.(*dbmocks.ArgoDB).EXPECT().GetCluster(mock.Anything, newCluster.Server).Return(newCluster, nil).Maybe()
	c.onObjectUpdated = func(apps map[string]bool, _ corev1.ObjectReference) {
		refreshed <- apps
	}
	c.handleAddEvent(newCluster)
	c.appInformer = appInformer
	_, err := c.getCluster(oldCluster) // deleted without the watch seeing it yet
	require.Error(t, err)

	c.handleDeleteEvent(oldCluster.Server, oldCluster.ID)

	select {
	case apps := <-refreshed:
		assert.Equal(t, map[string]bool{"argocd/app": true}, apps)
	case <-time.After(10 * time.Second):
		t.Fatal("the apps of the cluster were not refreshed")
	}
	_, err = c.getCluster(oldCluster)
	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// A cluster whose server URL change was not delivered (e.g. the modified secret could not be converted) is recorded
// under its previous server: its deletion must remove that record as well.
func TestHandleDeleteEvent_RemovesClusterRecordedUnderPreviousServer(t *testing.T) {
	t.Parallel()
	oldCluster, newCluster := testClusters("https://mycluster")
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(oldCluster)
	c.handleDeleteEvent("https://moved", oldCluster.ID)

	_, err := c.getCluster(newCluster)

	require.NoError(t, err)
	assertClusterCacheBuiltFrom(t, c, newCluster)
}

// The IDs of deleted clusters are forgotten after deletedClusterRetention.
func TestMarkClusterDeleted_ForgetsOldDeletions(t *testing.T) {
	t.Parallel()
	c := newClusterEventTestCache(t, 1)
	c.deletedClusterIDs = map[string]time.Time{"old-uid": time.Now().Add(-deletedClusterRetention - time.Minute), "recent-uid": time.Now()}

	c.markClusterDeleted("new-uid")

	assert.NotContains(t, c.deletedClusterIDs, "old-uid")
	assert.Contains(t, c.deletedClusterIDs, "recent-uid")
	assert.Contains(t, c.deletedClusterIDs, "new-uid")
}

// A refresh requested on another cluster sharing the server URL must invalidate the entry without replacing it.
func TestHandleModEvent_HonorsRefreshRequestOfOtherLiveCluster(t *testing.T) {
	t.Parallel()
	first, second := testClusters("https://mycluster")
	lastSync := time.Now().Add(-time.Minute)
	clusterCache := &mocks.ClusterCache{}
	clusterCache.EXPECT().GetClusterInfo().Return(cache.ClusterInfo{LastCacheSyncTime: &lastSync})
	clusterCache.EXPECT().Invalidate().Return().Once()
	clusterCache.EXPECT().EnsureSynced().Return(nil).Maybe()
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(first)
	c.handleAddEvent(second)
	c.clusters[first.Server] = clusterCache
	c.clusterSources = map[string]*appv1.Cluster{first.Server: first.DeepCopy()}
	hosts := &clusterHostsEntry{}
	c.hosts[first.Server] = hosts
	refreshed := second.DeepCopy()
	refreshed.RefreshRequestedAt = &metav1.Time{Time: time.Now()}

	c.handleModEvent(second, refreshed)

	clusterCache.AssertExpectations(t)
	assert.Same(t, clusterCache, c.clusters[first.Server])
	assert.NotSame(t, hosts, c.hosts[first.Server], "the hosts index must be reset with the invalidated cache")
	assert.Equal(t, first.ID, c.clusterSources[first.Server].ID)
}

// When another cluster sharing the server URL moves the server to another shard, the entry must be dropped.
func TestHandleModEvent_DropsEntryWhenOtherLiveClusterMovesToAnotherShard(t *testing.T) {
	t.Parallel()
	shard0, shard1 := int64(0), int64(1)
	first, second := testClusters("https://mycluster")
	first.Shard, second.Shard = &shard0, &shard0
	clusterCache := &mocks.ClusterCache{}
	clusterCache.EXPECT().Invalidate().Return().Once()
	c := newClusterEventTestCache(t, 2)
	c.handleAddEvent(first)
	c.handleAddEvent(second)
	c.clusters[first.Server] = clusterCache
	c.clusterSources = map[string]*appv1.Cluster{first.Server: first.DeepCopy()}
	moved := second.DeepCopy()
	moved.Shard = &shard1

	c.handleModEvent(second, moved)

	clusterCache.AssertExpectations(t)
	assert.NotContains(t, c.clusters, first.Server)
}

// Replacing the configuration of an entry must use the current default CA bundle, not the one captured in the event.
func TestHandleAddEvent_UsesCurrentDefaultCABundle(t *testing.T) {
	t.Parallel()
	caBundle := []byte(strings.TrimSpace(testutil.MustLoadFileToString("../../test/fixture/certs/argocd-test-ca.crt")))
	serverCert, err := tls.LoadX509KeyPair("../../test/fixture/certs/argocd-test-server.crt", "../../test/fixture/certs/argocd-test-server.key")
	require.NoError(t, err)
	var reached atomic.Bool
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Store(true)
		w.WriteHeader(http.StatusNotFound)
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}}
	server.StartTLS()
	t.Cleanup(server.Close)
	oldCluster := &appv1.Cluster{ID: "old-uid", Server: server.URL, Config: appv1.ClusterConfig{BearerToken: "old"}}
	newCluster := &appv1.Cluster{ID: "new-uid", Server: server.URL, Config: appv1.ClusterConfig{BearerToken: "new"}} // no DefaultCABundle captured
	c := newClusterEventTestCache(t, 1)
	c.cacheSettings = cacheSettings{clusterCABundle: caBundle}
	c.clusterSharding.Init(&appv1.ClusterList{Items: []appv1.Cluster{*oldCluster}}, &appv1.ApplicationList{})
	_, err = c.getCluster(oldCluster)
	require.NoError(t, err)

	c.handleAddEvent(newCluster)

	assert.Eventually(t, reached.Load, 10*time.Second, 10*time.Millisecond, "the replaced configuration must trust the current default CA bundle")
}

// The periodic resync of another cluster with the same server URL must not change which cluster an entry follows.
func TestHandleModEvent_KeepsSourceOfEntryForOtherLiveCluster(t *testing.T) {
	t.Parallel()
	first, second := testClusters("https://mycluster")
	clusterCache := &mocks.ClusterCache{}
	clusterCache.EXPECT().Invalidate(mock.Anything).Panic("should not invalidate").Maybe()
	clusterCache.EXPECT().Invalidate(mock.Anything, mock.Anything).Panic("should not invalidate").Maybe()
	c := newClusterEventTestCache(t, 1)
	c.handleAddEvent(first)
	c.handleAddEvent(second)
	c.clusters[first.Server] = clusterCache
	c.clusterSources = map[string]*appv1.Cluster{first.Server: first.DeepCopy()}

	c.handleModEvent(second, second)

	assert.Equal(t, first.ID, c.clusterSources[first.Server].ID)
}

func TestHandleAddEvent_ClusterExcluded(t *testing.T) {
	t.Parallel()
	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetApplicationControllerReplicas().Return(1).Maybe()
	clustersCache := liveStateCache{
		clusters:        map[string]cache.ClusterCache{},
		clusterSharding: sharding.NewClusterSharding(db, 0, 2, common.DefaultShardingAlgorithm),
	}
	clustersCache.handleAddEvent(&appv1.Cluster{
		Server: "https://mycluster",
		Config: appv1.ClusterConfig{Username: "bar"},
	})

	assert.Empty(t, clustersCache.clusters)
}

func TestHandleDeleteEvent_CacheDeadlock(t *testing.T) {
	t.Parallel()
	testCluster := &appv1.Cluster{
		Server: "https://mycluster",
		Config: appv1.ClusterConfig{Username: "bar"},
	}
	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetApplicationControllerReplicas().Return(1)
	fakeClient := fake.NewClientset()
	settingsMgr := argosettings.NewSettingsManager(t.Context(), fakeClient, "argocd")
	gitopsEngineClusterCache := &mocks.ClusterCache{}
	clustersCache := liveStateCache{
		clusters: map[string]cache.ClusterCache{
			testCluster.Server: gitopsEngineClusterCache,
		},
		clusterSharding: sharding.NewClusterSharding(db, 0, 1, common.DefaultShardingAlgorithm),
		settingsMgr:     settingsMgr,
		lock:            sync.RWMutex{},
	}
	channel := make(chan string)
	// Mocked lock held by the gitops-engine cluster cache
	gitopsEngineClusterCacheLock := sync.Mutex{}
	// Ensure completion of both EnsureSynced and Invalidate
	ensureSyncedCompleted := sync.Mutex{}
	invalidateCompleted := sync.Mutex{}
	// Locks to force trigger condition during test
	// Condition order:
	//   EnsuredSynced -> Locks gitops-engine
	//   handleDeleteEvent -> Locks liveStateCache
	//   EnsureSynced via sync, newResource, populateResourceInfoHandler -> attempts to Lock liveStateCache
	//   handleDeleteEvent via cluster.Invalidate -> attempts to Lock gitops-engine
	handleDeleteWasCalled := sync.Mutex{}
	engineHoldsEngineLock := sync.Mutex{}
	ensureSyncedCompleted.Lock()
	invalidateCompleted.Lock()
	handleDeleteWasCalled.Lock()
	engineHoldsEngineLock.Lock()

	gitopsEngineClusterCache.EXPECT().EnsureSynced().Run(func() {
		gitopsEngineClusterCacheLock.Lock()
		t.Log("EnsureSynced: Engine has engine lock")
		engineHoldsEngineLock.Unlock()
		defer gitopsEngineClusterCacheLock.Unlock()
		// Wait until handleDeleteEvent holds the liveStateCache lock
		handleDeleteWasCalled.Lock()
		// Try and obtain the liveStateCache lock
		clustersCache.lock.Lock()
		t.Log("EnsureSynced: Engine has LiveStateCache lock")
		clustersCache.lock.Unlock()
		ensureSyncedCompleted.Unlock()
	}).Return(nil).Once()

	gitopsEngineClusterCache.EXPECT().Invalidate().Run(func(_ ...cache.UpdateSettingsFunc) {
		// Allow EnsureSynced to continue now that we're in the deadlock condition
		handleDeleteWasCalled.Unlock()
		// Wait until gitops engine holds the gitops lock
		// This prevents timing issues if we reach this point before EnsureSynced has obtained the lock
		engineHoldsEngineLock.Lock()
		t.Log("Invalidate: Engine has engine lock")
		engineHoldsEngineLock.Unlock()
		// Lock engine lock
		gitopsEngineClusterCacheLock.Lock()
		t.Log("Invalidate: Invalidate has engine lock")
		gitopsEngineClusterCacheLock.Unlock()
		invalidateCompleted.Unlock()
	}).Return().Maybe()
	go func() {
		// Start the gitops-engine lock holds
		go func() {
			err := gitopsEngineClusterCache.EnsureSynced()
			if err != nil {
				assert.Fail(t, err.Error())
			}
		}()
		// Run in background
		go clustersCache.handleDeleteEvent(testCluster.Server, testCluster.ID)
		// Allow execution to continue on clusters cache call to trigger lock
		ensureSyncedCompleted.Lock()
		invalidateCompleted.Lock()
		t.Log("Competing functions were able to obtain locks")
		invalidateCompleted.Unlock()
		ensureSyncedCompleted.Unlock()
		channel <- "PASSED"
	}()
	select {
	case str := <-channel:
		assert.Equal(t, "PASSED", str, str)
	case <-time.After(5 * time.Second):
		assert.Fail(t, "Ended up in deadlock")
	}
}

func TestIsRetryableError(t *testing.T) {
	t.Parallel()
	var (
		tlsHandshakeTimeoutErr net.Error = netError("net/http: TLS handshake timeout")
		ioTimeoutErr           net.Error = netError("i/o timeout")
		connectionTimedout     net.Error = netError("connection timed out")
		connectionReset        net.Error = netError("connection reset by peer")
	)
	t.Run("Nil", func(t *testing.T) {
		t.Parallel()
		assert.False(t, isRetryableError(nil))
	})
	t.Run("ResourceQuotaConflictErr", func(t *testing.T) {
		t.Parallel()
		assert.False(t, isRetryableError(apierrors.NewConflict(schema.GroupResource{}, "", nil)))
		assert.True(t, isRetryableError(apierrors.NewConflict(schema.GroupResource{Group: "v1", Resource: "resourcequotas"}, "", nil)))
	})
	t.Run("ExceededQuotaErr", func(t *testing.T) {
		t.Parallel()
		assert.False(t, isRetryableError(apierrors.NewForbidden(schema.GroupResource{}, "", nil)))
		assert.True(t, isRetryableError(apierrors.NewForbidden(schema.GroupResource{Group: "v1", Resource: "pods"}, "", errors.New("exceeded quota"))))
	})
	t.Run("TooManyRequestsDNS", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isRetryableError(apierrors.NewTooManyRequests("", 0)))
	})
	t.Run("DNSError", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isRetryableError(&net.DNSError{}))
	})
	t.Run("OpError", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isRetryableError(&net.OpError{}))
	})
	t.Run("UnknownNetworkError", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isRetryableError(net.UnknownNetworkError("")))
	})
	t.Run("ConnectionClosedErr", func(t *testing.T) {
		t.Parallel()
		assert.False(t, isRetryableError(&url.Error{Err: errors.New("")}))
		assert.True(t, isRetryableError(&url.Error{Err: errors.New("Connection closed by foreign host")}))
	})
	t.Run("TLSHandshakeTimeout", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isRetryableError(tlsHandshakeTimeoutErr))
	})
	t.Run("IOHandshakeTimeout", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isRetryableError(ioTimeoutErr))
	})
	t.Run("ConnectionTimeout", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isRetryableError(connectionTimedout))
	})
	t.Run("ConnectionReset", func(t *testing.T) {
		t.Parallel()
		assert.True(t, isRetryableError(connectionReset))
	})
}

func Test_asResourceNode_owner_refs(t *testing.T) {
	resNode := asResourceNode(&cache.Resource{
		ResourceVersion: "",
		Ref: corev1.ObjectReference{
			APIVersion: "v1",
		},
		OwnerRefs: []metav1.OwnerReference{
			{
				APIVersion: "v1",
				Kind:       "ConfigMap",
				Name:       "cm-1",
			},
			{
				APIVersion: "v1",
				Kind:       "ConfigMap",
				Name:       "cm-2",
			},
		},
		CreationTimestamp: nil,
		Info:              nil,
		Resource:          nil,
	}, nil)
	expected := appv1.ResourceNode{
		Version: "v1",
		ParentRefs: []appv1.ResourceRef{
			{
				Group:   "",
				Kind:    "ConfigMap",
				Version: "v1",
				Name:    "cm-1",
			},
			{
				Group:   "",
				Kind:    "ConfigMap",
				Version: "v1",
				Name:    "cm-2",
			},
		},
		Info:            nil,
		NetworkingInfo:  nil,
		ResourceVersion: "",
		Images:          nil,
		Health:          nil,
		CreatedAt:       nil,
	}
	assert.Equal(t, expected, resNode)
}

func Test_getAppRecursive(t *testing.T) {
	for _, tt := range []struct {
		name     string
		r        *cache.Resource
		ns       map[kube.ResourceKey]*cache.Resource
		wantName string
		wantOK   assert.BoolAssertionFunc
	}{
		{
			name: "ok: cm1->app1",
			r: &cache.Resource{
				Ref: corev1.ObjectReference{
					Name: "cm1",
				},
				OwnerRefs: []metav1.OwnerReference{
					{Name: "app1"},
				},
			},
			ns: map[kube.ResourceKey]*cache.Resource{
				kube.NewResourceKey("", "", "", "app1"): {
					Info: &ResourceInfo{
						AppName: "app1",
					},
				},
			},
			wantName: "app1",
			wantOK:   assert.True,
		},
		{
			name: "ok: cm1->cm2->app1",
			r: &cache.Resource{
				Ref: corev1.ObjectReference{
					Name: "cm1",
				},
				OwnerRefs: []metav1.OwnerReference{
					{Name: "cm2"},
				},
			},
			ns: map[kube.ResourceKey]*cache.Resource{
				kube.NewResourceKey("", "", "", "cm2"): {
					Ref: corev1.ObjectReference{
						Name: "cm2",
					},
					OwnerRefs: []metav1.OwnerReference{
						{Name: "app1"},
					},
				},
				kube.NewResourceKey("", "", "", "app1"): {
					Info: &ResourceInfo{
						AppName: "app1",
					},
				},
			},
			wantName: "app1",
			wantOK:   assert.True,
		},
		{
			name: "cm1->cm2->app1 & cm1->cm3->app1",
			r: &cache.Resource{
				Ref: corev1.ObjectReference{
					Name: "cm1",
				},
				OwnerRefs: []metav1.OwnerReference{
					{Name: "cm2"},
					{Name: "cm3"},
				},
			},
			ns: map[kube.ResourceKey]*cache.Resource{
				kube.NewResourceKey("", "", "", "cm2"): {
					Ref: corev1.ObjectReference{
						Name: "cm2",
					},
					OwnerRefs: []metav1.OwnerReference{
						{Name: "app1"},
					},
				},
				kube.NewResourceKey("", "", "", "cm3"): {
					Ref: corev1.ObjectReference{
						Name: "cm3",
					},
					OwnerRefs: []metav1.OwnerReference{
						{Name: "app1"},
					},
				},
				kube.NewResourceKey("", "", "", "app1"): {
					Info: &ResourceInfo{
						AppName: "app1",
					},
				},
			},
			wantName: "app1",
			wantOK:   assert.True,
		},
		{
			// Nothing cycle.
			// Issue #11699, fixed #12667.
			name: "ok: cm1->cm2 & cm1->cm3->cm2 & cm1->cm3->app1",
			r: &cache.Resource{
				Ref: corev1.ObjectReference{
					Name: "cm1",
				},
				OwnerRefs: []metav1.OwnerReference{
					{Name: "cm2"},
					{Name: "cm3"},
				},
			},
			ns: map[kube.ResourceKey]*cache.Resource{
				kube.NewResourceKey("", "", "", "cm2"): {
					Ref: corev1.ObjectReference{
						Name: "cm2",
					},
				},
				kube.NewResourceKey("", "", "", "cm3"): {
					Ref: corev1.ObjectReference{
						Name: "cm3",
					},
					OwnerRefs: []metav1.OwnerReference{
						{Name: "cm2"},
						{Name: "app1"},
					},
				},
				kube.NewResourceKey("", "", "", "app1"): {
					Info: &ResourceInfo{
						AppName: "app1",
					},
				},
			},
			wantName: "app1",
			wantOK:   assert.True,
		},
		{
			name: "cycle: cm1<->cm2",
			r: &cache.Resource{
				Ref: corev1.ObjectReference{
					Name: "cm1",
				},
				OwnerRefs: []metav1.OwnerReference{
					{Name: "cm2"},
				},
			},
			ns: map[kube.ResourceKey]*cache.Resource{
				kube.NewResourceKey("", "", "", "cm1"): {
					Ref: corev1.ObjectReference{
						Name: "cm1",
					},
					OwnerRefs: []metav1.OwnerReference{
						{Name: "cm2"},
					},
				},
				kube.NewResourceKey("", "", "", "cm2"): {
					Ref: corev1.ObjectReference{
						Name: "cm2",
					},
					OwnerRefs: []metav1.OwnerReference{
						{Name: "cm1"},
					},
				},
			},
			wantName: "",
			wantOK:   assert.False,
		},
		{
			name: "cycle: cm1->cm2->cm3->cm1",
			r: &cache.Resource{
				Ref: corev1.ObjectReference{
					Name: "cm1",
				},
				OwnerRefs: []metav1.OwnerReference{
					{Name: "cm2"},
				},
			},
			ns: map[kube.ResourceKey]*cache.Resource{
				kube.NewResourceKey("", "", "", "cm1"): {
					Ref: corev1.ObjectReference{
						Name: "cm1",
					},
					OwnerRefs: []metav1.OwnerReference{
						{Name: "cm2"},
					},
				},
				kube.NewResourceKey("", "", "", "cm2"): {
					Ref: corev1.ObjectReference{
						Name: "cm2",
					},
					OwnerRefs: []metav1.OwnerReference{
						{Name: "cm3"},
					},
				},
				kube.NewResourceKey("", "", "", "cm3"): {
					Ref: corev1.ObjectReference{
						Name: "cm3",
					},
					OwnerRefs: []metav1.OwnerReference{
						{Name: "cm1"},
					},
				},
			},
			wantName: "",
			wantOK:   assert.False,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			visited := map[kube.ResourceKey]bool{}
			got, ok := getAppRecursive(tt.r, tt.ns, visited)
			assert.Equal(t, tt.wantName, got)
			tt.wantOK(t, ok)
		})
	}
}

func TestSkipResourceUpdate(t *testing.T) {
	t.Parallel()
	var (
		hash1X = "x"
		hash2Y = "y"
		hash3X = "x"
	)
	info := &ResourceInfo{
		manifestHash: hash1X,
		Health: &health.HealthStatus{
			Status:  health.HealthStatusHealthy,
			Message: "default",
		},
	}
	t.Run("Nil", func(t *testing.T) {
		t.Parallel()
		assert.False(t, skipResourceUpdate(nil, nil))
	})
	t.Run("From Nil", func(t *testing.T) {
		t.Parallel()
		assert.False(t, skipResourceUpdate(nil, info))
	})
	t.Run("To Nil", func(t *testing.T) {
		t.Parallel()
		assert.False(t, skipResourceUpdate(info, nil))
	})
	t.Run("No hash", func(t *testing.T) {
		t.Parallel()
		assert.False(t, skipResourceUpdate(&ResourceInfo{}, &ResourceInfo{}))
	})
	t.Run("Same hash", func(t *testing.T) {
		t.Parallel()
		assert.True(t, skipResourceUpdate(&ResourceInfo{
			manifestHash: hash1X,
		}, &ResourceInfo{
			manifestHash: hash1X,
		}))
	})
	t.Run("Same hash value", func(t *testing.T) {
		t.Parallel()
		assert.True(t, skipResourceUpdate(&ResourceInfo{
			manifestHash: hash1X,
		}, &ResourceInfo{
			manifestHash: hash3X,
		}))
	})
	t.Run("Different hash value", func(t *testing.T) {
		t.Parallel()
		assert.False(t, skipResourceUpdate(&ResourceInfo{
			manifestHash: hash1X,
		}, &ResourceInfo{
			manifestHash: hash2Y,
		}))
	})
	t.Run("Same hash, empty health", func(t *testing.T) {
		t.Parallel()
		assert.True(t, skipResourceUpdate(&ResourceInfo{
			manifestHash: hash1X,
			Health:       &health.HealthStatus{},
		}, &ResourceInfo{
			manifestHash: hash3X,
			Health:       &health.HealthStatus{},
		}))
	})
	t.Run("Same hash, old health", func(t *testing.T) {
		t.Parallel()
		assert.False(t, skipResourceUpdate(&ResourceInfo{
			manifestHash: hash1X,
			Health: &health.HealthStatus{
				Status: health.HealthStatusHealthy,
			},
		}, &ResourceInfo{
			manifestHash: hash3X,
			Health:       nil,
		}))
	})
	t.Run("Same hash, new health", func(t *testing.T) {
		t.Parallel()
		assert.False(t, skipResourceUpdate(&ResourceInfo{
			manifestHash: hash1X,
			Health:       &health.HealthStatus{},
		}, &ResourceInfo{
			manifestHash: hash3X,
			Health: &health.HealthStatus{
				Status: health.HealthStatusHealthy,
			},
		}))
	})
	t.Run("Same hash, same health", func(t *testing.T) {
		t.Parallel()
		assert.True(t, skipResourceUpdate(&ResourceInfo{
			manifestHash: hash1X,
			Health: &health.HealthStatus{
				Status:  health.HealthStatusHealthy,
				Message: "same",
			},
		}, &ResourceInfo{
			manifestHash: hash3X,
			Health: &health.HealthStatus{
				Status:  health.HealthStatusHealthy,
				Message: "same",
			},
		}))
	})
	t.Run("Same hash, different health status", func(t *testing.T) {
		t.Parallel()
		assert.False(t, skipResourceUpdate(&ResourceInfo{
			manifestHash: hash1X,
			Health: &health.HealthStatus{
				Status:  health.HealthStatusHealthy,
				Message: "same",
			},
		}, &ResourceInfo{
			manifestHash: hash3X,
			Health: &health.HealthStatus{
				Status:  health.HealthStatusDegraded,
				Message: "same",
			},
		}))
	})
	t.Run("Same hash, different health message", func(t *testing.T) {
		t.Parallel()
		assert.True(t, skipResourceUpdate(&ResourceInfo{
			manifestHash: hash1X,
			Health: &health.HealthStatus{
				Status:  health.HealthStatusHealthy,
				Message: "same",
			},
		}, &ResourceInfo{
			manifestHash: hash3X,
			Health: &health.HealthStatus{
				Status:  health.HealthStatusHealthy,
				Message: "different",
			},
		}))
	})
}

func TestShouldHashManifest(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		appName     string
		gvk         schema.GroupVersionKind
		un          *unstructured.Unstructured
		annotations map[string]string
		want        bool
	}{
		{
			name:    "appName not empty gvk matches",
			appName: "MyApp",
			gvk:     schema.GroupVersionKind{Group: application.Group, Kind: application.ApplicationKind},
			un:      &unstructured.Unstructured{},
			want:    true,
		},
		{
			name:    "appName empty",
			appName: "",
			gvk:     schema.GroupVersionKind{Group: application.Group, Kind: application.ApplicationKind},
			un:      &unstructured.Unstructured{},
			want:    true,
		},
		{
			name:    "appName empty group not match",
			appName: "",
			gvk:     schema.GroupVersionKind{Group: "group1", Kind: application.ApplicationKind},
			un:      &unstructured.Unstructured{},
			want:    false,
		},
		{
			name:    "appName empty kind not match",
			appName: "",
			gvk:     schema.GroupVersionKind{Group: application.Group, Kind: "kind1"},
			un:      &unstructured.Unstructured{},
			want:    false,
		},
		{
			name:        "argocd.argoproj.io/ignore-resource-updates=true",
			appName:     "",
			gvk:         schema.GroupVersionKind{Group: application.Group, Kind: "kind1"},
			un:          &unstructured.Unstructured{},
			annotations: map[string]string{"argocd.argoproj.io/ignore-resource-updates": "true"},
			want:        true,
		},
		{
			name:        "argocd.argoproj.io/ignore-resource-updates=invalid",
			appName:     "",
			gvk:         schema.GroupVersionKind{Group: application.Group, Kind: "kind1"},
			un:          &unstructured.Unstructured{},
			annotations: map[string]string{"argocd.argoproj.io/ignore-resource-updates": "invalid"},
			want:        false,
		},
		{
			name:        "argocd.argoproj.io/ignore-resource-updates=false",
			appName:     "",
			gvk:         schema.GroupVersionKind{Group: application.Group, Kind: "kind1"},
			un:          &unstructured.Unstructured{},
			annotations: map[string]string{"argocd.argoproj.io/ignore-resource-updates": "false"},
			want:        false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if test.annotations != nil {
				test.un.SetAnnotations(test.annotations)
			}
			got := shouldHashManifest(test.appName, test.gvk, test.un)
			require.Equalf(t, test.want, got, "test=%v", test.name)
		})
	}
}

func Test_GetVersionsInfo_error_redacted(t *testing.T) {
	c := liveStateCache{}
	cluster := &appv1.Cluster{
		Server: "https://localhost:1234",
		Config: appv1.ClusterConfig{
			Username: "admin",
			Password: "password",
		},
	}
	_, _, err := c.GetVersionsInfo(cluster)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "password")
}

func TestLoadCacheSettings(t *testing.T) {
	t.Parallel()
	_, settingsManager := fixtures(t.Context(), map[string]string{
		"application.instanceLabelKey":       "testLabel",
		"application.resourceTrackingMethod": string(appv1.TrackingMethodLabel),
		"installationID":                     "123456789",
	})
	ch := liveStateCache{
		settingsMgr: settingsManager,
	}
	label, err := settingsManager.GetAppInstanceLabelKey()
	require.NoError(t, err)
	trackingMethod, err := settingsManager.GetTrackingMethod()
	require.NoError(t, err)
	res, err := ch.loadCacheSettings()
	require.NoError(t, err)

	assert.Equal(t, label, res.appInstanceLabelKey)
	assert.Equal(t, string(appv1.TrackingMethodLabel), trackingMethod)
	assert.Equal(t, "123456789", res.installationID)

	// By default the values won't be nil
	assert.NotNil(t, res.resourceOverrides)
	assert.NotNil(t, res.clusterSettings)
	assert.True(t, res.ignoreResourceUpdatesEnabled)
	assert.NotNil(t, res.resourceUpdatesNormalizer)
}

func TestLoadCacheSettings_InvalidIgnoreResourceUpdatesRuleLeavesNoNormalizer(t *testing.T) {
	t.Parallel()
	_, settingsManager := fixtures(t.Context(), map[string]string{
		"resource.customizations.ignoreResourceUpdates.apps_Deployment": "jqPathExpressions:\n- '.metadata['\n",
	})
	ch := liveStateCache{
		settingsMgr: settingsManager,
	}

	res, err := ch.loadCacheSettings()
	require.NoError(t, err)

	assert.Nil(t, res.resourceUpdatesNormalizer)
	assert.True(t, res.ignoreResourceUpdatesEnabled)
}

func Test_ownerRefGV(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		input    metav1.OwnerReference
		expected schema.GroupVersion
	}{
		{
			name: "valid API Version",
			input: metav1.OwnerReference{
				APIVersion: "apps/v1",
			},
			expected: schema.GroupVersion{
				Group:   "apps",
				Version: "v1",
			},
		},
		{
			name: "custom defined version",
			input: metav1.OwnerReference{
				APIVersion: "custom-version",
			},
			expected: schema.GroupVersion{
				Version: "custom-version",
				Group:   "",
			},
		},
		{
			name: "empty APIVersion",
			input: metav1.OwnerReference{
				APIVersion: "",
			},
			expected: schema.GroupVersion{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			res := ownerRefGV(tt.input)
			assert.Equal(t, tt.expected, res)
		})
	}
}

func Test_asResourceNode_cross_namespace_parent(t *testing.T) {
	// Test that a namespaced resource with a cluster-scoped parent
	// correctly sets the parent namespace to empty string

	// Create a Role (namespaced) with an owner reference to a ClusterRole (cluster-scoped)
	roleResource := &cache.Resource{
		Ref: corev1.ObjectReference{
			APIVersion: "rbac.authorization.k8s.io/v1",
			Kind:       "Role",
			Namespace:  "my-namespace",
			Name:       "my-role",
		},
		OwnerRefs: []metav1.OwnerReference{
			{
				APIVersion: "rbac.authorization.k8s.io/v1",
				Kind:       "ClusterRole",
				Name:       "my-cluster-role",
				UID:        "cluster-role-uid",
			},
		},
	}

	// Create namespace resources map (ClusterRole won't be in here since it's cluster-scoped)
	namespaceResources := map[kube.ResourceKey]*cache.Resource{
		// Add some other namespace resources but not the ClusterRole
		{
			Group:     "rbac.authorization.k8s.io",
			Kind:      "Role",
			Namespace: "my-namespace",
			Name:      "other-role",
		}: {
			Ref: corev1.ObjectReference{
				APIVersion: "rbac.authorization.k8s.io/v1",
				Kind:       "Role",
				Namespace:  "my-namespace",
				Name:       "other-role",
			},
		},
	}

	resNode := asResourceNode(roleResource, namespaceResources)

	// The parent reference should have empty namespace since ClusterRole is cluster-scoped
	assert.Len(t, resNode.ParentRefs, 1)
	assert.Equal(t, "ClusterRole", resNode.ParentRefs[0].Kind)
	assert.Equal(t, "my-cluster-role", resNode.ParentRefs[0].Name)
	assert.Empty(t, resNode.ParentRefs[0].Namespace, "ClusterRole parent should have empty namespace")
}

func Test_asResourceNode_same_namespace_parent(t *testing.T) {
	// Test that a namespaced resource with a namespaced parent in the same namespace
	// correctly sets the parent namespace

	// Create a ReplicaSet with an owner reference to a Deployment (both namespaced)
	rsResource := &cache.Resource{
		Ref: corev1.ObjectReference{
			APIVersion: "apps/v1",
			Kind:       "ReplicaSet",
			Namespace:  "my-namespace",
			Name:       "my-rs",
		},
		OwnerRefs: []metav1.OwnerReference{
			{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       "my-deployment",
				UID:        "deployment-uid",
			},
		},
	}

	// Create namespace resources map with the Deployment
	deploymentKey := kube.ResourceKey{
		Group:     "apps",
		Kind:      "Deployment",
		Namespace: "my-namespace",
		Name:      "my-deployment",
	}
	namespaceResources := map[kube.ResourceKey]*cache.Resource{
		deploymentKey: {
			Ref: corev1.ObjectReference{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Namespace:  "my-namespace",
				Name:       "my-deployment",
				UID:        "deployment-uid",
			},
			Resource: &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": "apps/v1",
					"kind":       "Deployment",
					"metadata": map[string]any{
						"name":      "my-deployment",
						"namespace": "my-namespace",
						"uid":       "deployment-uid",
					},
				},
			},
		},
	}

	resNode := asResourceNode(rsResource, namespaceResources)

	// The parent reference should have the same namespace
	assert.Len(t, resNode.ParentRefs, 1)
	assert.Equal(t, "Deployment", resNode.ParentRefs[0].Kind)
	assert.Equal(t, "my-deployment", resNode.ParentRefs[0].Name)
	assert.Equal(t, "my-namespace", resNode.ParentRefs[0].Namespace, "Deployment parent should have same namespace")
}

func setClusterCacheEnv(t *testing.T, value string) {
	t.Helper()
	for _, name := range []string{
		EnvClusterCacheResyncDuration,
		EnvClusterCacheWatchResyncDuration,
		EnvClusterSyncRetryTimeoutDuration,
		EnvClusterCacheListPageSize,
		EnvClusterCacheListPageBufferSize,
		EnvClusterCacheListSemaphore,
		EnvClusterCacheAttemptLimit,
		EnvClusterCacheRetryUseBackoff,
		EnvClusterCacheBatchEventsProcessing,
		EnvClusterCacheEventsProcessingInterval,
	} {
		t.Setenv(name, value)
	}
}

func defaultClusterCacheConfig() ClusterCacheConfig {
	return ClusterCacheConfig{
		ResyncDuration:           12 * time.Hour,
		WatchResyncDuration:      10 * time.Minute,
		SyncRetryTimeout:         10 * time.Second,
		ListPageSize:             500,
		ListPageBufferSize:       1,
		ListSemaphoreSize:        50,
		AttemptLimit:             1,
		RetryUseBackoff:          false,
		BatchEventsProcessing:    true,
		EventsProcessingInterval: 100 * time.Millisecond,
	}
}

func TestClusterCacheConfigFromEnv(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		setClusterCacheEnv(t, "")
		assert.Equal(t, defaultClusterCacheConfig(), ClusterCacheConfigFromEnv())
	})

	t.Run("overrides", func(t *testing.T) {
		setClusterCacheEnv(t, "")
		t.Setenv(EnvClusterCacheResyncDuration, "6h")
		t.Setenv(EnvClusterCacheWatchResyncDuration, "5m")
		t.Setenv(EnvClusterSyncRetryTimeoutDuration, "30s")
		t.Setenv(EnvClusterCacheListPageSize, "250")
		t.Setenv(EnvClusterCacheListPageBufferSize, "4")
		t.Setenv(EnvClusterCacheListSemaphore, "10")
		t.Setenv(EnvClusterCacheAttemptLimit, "3")
		t.Setenv(EnvClusterCacheRetryUseBackoff, "true")
		t.Setenv(EnvClusterCacheBatchEventsProcessing, "false")
		t.Setenv(EnvClusterCacheEventsProcessingInterval, "1s")

		assert.Equal(t, ClusterCacheConfig{
			ResyncDuration:           6 * time.Hour,
			WatchResyncDuration:      5 * time.Minute,
			SyncRetryTimeout:         30 * time.Second,
			ListPageSize:             250,
			ListPageBufferSize:       4,
			ListSemaphoreSize:        10,
			AttemptLimit:             3,
			RetryUseBackoff:          true,
			BatchEventsProcessing:    false,
			EventsProcessingInterval: time.Second,
		}, ClusterCacheConfigFromEnv())
	})

	t.Run("out of range values fall back to defaults", func(t *testing.T) {
		setClusterCacheEnv(t, "")
		t.Setenv(EnvClusterCacheResyncDuration, "-1s")
		t.Setenv(EnvClusterCacheListPageSize, "-1")
		t.Setenv(EnvClusterCacheListPageBufferSize, "0")
		t.Setenv(EnvClusterCacheAttemptLimit, "0")
		t.Setenv(EnvClusterCacheEventsProcessingInterval, "invalid")

		assert.Equal(t, defaultClusterCacheConfig(), ClusterCacheConfigFromEnv())
	})

	t.Run("zero values that would break the cluster cache fall back to defaults", func(t *testing.T) {
		setClusterCacheEnv(t, "")
		t.Setenv(EnvClusterCacheListSemaphore, "0")
		t.Setenv(EnvClusterCacheEventsProcessingInterval, "0s")

		cfg := ClusterCacheConfigFromEnv()

		assert.Equal(t, defaultClusterCacheConfig(), cfg)
		require.NoError(t, cfg.Validate())
	})

	t.Run("every value set to zero keeps the zero values that are allowed", func(t *testing.T) {
		setClusterCacheEnv(t, "0")

		cfg := ClusterCacheConfigFromEnv()

		want := defaultClusterCacheConfig()
		want.ResyncDuration = 0
		want.WatchResyncDuration = 0
		want.SyncRetryTimeout = 0
		want.ListPageSize = 0
		assert.Equal(t, want, cfg)
		require.NoError(t, cfg.Validate())
	})
}

func TestClusterCacheConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*ClusterCacheConfig)
		wantErr string
	}{
		{name: "defaults", modify: func(*ClusterCacheConfig) {}},
		{name: "zero values within range", modify: func(c *ClusterCacheConfig) {
			c.ResyncDuration = 0
			c.ListPageSize = 0
		}},
		{name: "zero events processing interval without batch processing", modify: func(c *ClusterCacheConfig) {
			c.BatchEventsProcessing = false
			c.EventsProcessingInterval = 0
		}},
		{name: "zero events processing interval with batch processing", modify: func(c *ClusterCacheConfig) { c.EventsProcessingInterval = 0 }, wantErr: "events processing interval must be greater than 0"},
		{name: "negative resync duration", modify: func(c *ClusterCacheConfig) { c.ResyncDuration = -time.Second }, wantErr: "resync duration must not be negative"},
		{name: "negative watch resync duration", modify: func(c *ClusterCacheConfig) { c.WatchResyncDuration = -time.Second }, wantErr: "watch resync duration must not be negative"},
		{name: "negative sync retry timeout", modify: func(c *ClusterCacheConfig) { c.SyncRetryTimeout = -time.Second }, wantErr: "sync retry timeout must not be negative"},
		{name: "negative events processing interval", modify: func(c *ClusterCacheConfig) { c.EventsProcessingInterval = -time.Second }, wantErr: "events processing interval must not be negative"},
		{name: "negative list page size", modify: func(c *ClusterCacheConfig) { c.ListPageSize = -1 }, wantErr: "list page size must not be negative"},
		{name: "list page buffer size below 1", modify: func(c *ClusterCacheConfig) { c.ListPageBufferSize = 0 }, wantErr: "list page buffer size must be at least 1"},
		{name: "list semaphore size below 1", modify: func(c *ClusterCacheConfig) { c.ListSemaphoreSize = 0 }, wantErr: "list semaphore size must be at least 1"},
		{name: "attempt limit below 1", modify: func(c *ClusterCacheConfig) { c.AttemptLimit = 0 }, wantErr: "attempt limit must be at least 1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := defaultClusterCacheConfig()
			tt.modify(&cfg)
			err := cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}

	t.Run("reports every invalid value", func(t *testing.T) {
		cfg := defaultClusterCacheConfig()
		cfg.ListPageBufferSize = 0
		cfg.AttemptLimit = 0
		err := cfg.Validate()
		require.ErrorContains(t, err, "list page buffer size must be at least 1")
		require.ErrorContains(t, err, "attempt limit must be at least 1")
	})
}

func TestNewLiveStateCache_UsesClusterCacheConfig(t *testing.T) {
	cfg := defaultClusterCacheConfig()
	cfg.ListPageSize = 42
	cfg.AttemptLimit = 3
	opts := normalizers.IgnoreNormalizerOpts{JQExecutionTimeout: 7 * time.Second}

	c := NewLiveStateCache(nil, nil, nil, nil, nil, nil, nil, cfg, opts)

	assert.Equal(t, cfg, c.(*liveStateCache).clusterCacheConfig)
	assert.Equal(t, opts, c.(*liveStateCache).ignoreNormalizerOpts)
}

func engineField(t *testing.T, clusterCache any, path ...string) reflect.Value {
	t.Helper()
	v := reflect.ValueOf(clusterCache).Elem()
	for _, name := range path {
		v = v.FieldByName(name)
		require.Truef(t, v.IsValid(), "gitops-engine cluster cache has no field %q", name)
	}
	return reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).Elem()
}

func TestGetCluster_AppliesClusterCacheConfig(t *testing.T) {
	cfg := ClusterCacheConfig{
		ResyncDuration:           7 * time.Hour,
		WatchResyncDuration:      11 * time.Minute,
		SyncRetryTimeout:         13 * time.Second,
		ListPageSize:             42,
		ListPageBufferSize:       5,
		ListSemaphoreSize:        6,
		AttemptLimit:             3,
		RetryUseBackoff:          true,
		BatchEventsProcessing:    true,
		EventsProcessingInterval: 17 * time.Millisecond,
	}
	cluster := &appv1.Cluster{Server: "https://mycluster"}
	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetApplicationControllerReplicas().Return(1).Maybe()
	clusterSharding := sharding.NewClusterSharding(db, 0, 1, common.DefaultShardingAlgorithm)
	clusterSharding.Add(cluster)
	_, settingsMgr := fixtures(t.Context(), map[string]string{})
	c := &liveStateCache{
		clusters:           map[string]cache.ClusterCache{},
		hosts:              map[string]*clusterHostsEntry{},
		clusterSharding:    clusterSharding,
		settingsMgr:        settingsMgr,
		clusterCacheConfig: cfg,
	}

	clusterCache, err := c.getCluster(cluster)
	require.NoError(t, err)

	assert.Equal(t, cfg.ResyncDuration, engineField(t, clusterCache, "syncStatus", "resyncTimeout").Interface())
	assert.Equal(t, cfg.WatchResyncDuration, engineField(t, clusterCache, "watchResyncTimeout").Interface())
	assert.Equal(t, cfg.SyncRetryTimeout, engineField(t, clusterCache, "clusterSyncRetryTimeout").Interface())
	assert.Equal(t, cfg.ListPageSize, engineField(t, clusterCache, "listPageSize").Interface())
	assert.Equal(t, cfg.ListPageBufferSize, engineField(t, clusterCache, "listPageBufferSize").Interface())
	assert.Equal(t, cfg.AttemptLimit, engineField(t, clusterCache, "listRetryLimit").Interface())
	assert.Equal(t, cfg.RetryUseBackoff, engineField(t, clusterCache, "listRetryUseBackoff").Interface())
	assert.Equal(t, cfg.BatchEventsProcessing, engineField(t, clusterCache, "batchEventsProcessing").Interface())
	assert.Equal(t, cfg.EventsProcessingInterval, engineField(t, clusterCache, "eventProcessingInterval").Interface())

	sem := engineField(t, clusterCache, "listSemaphore").Interface().(cache.WeightedSemaphore)
	require.True(t, sem.TryAcquire(cfg.ListSemaphoreSize), "semaphore must allow its full size")
	assert.False(t, sem.TryAcquire(1), "semaphore must be exhausted at its size")
	sem.Release(cfg.ListSemaphoreSize)
	assert.False(t, sem.TryAcquire(cfg.ListSemaphoreSize+1), "semaphore must not exceed its size")
}

func newAppManagingCRD(name, server string, crds ...string) *appv1.Application {
	app := &appv1.Application{
		Name: name, Namespace: "argocd",
		Spec: appv1.ApplicationSpec{Destination: appv1.ApplicationDestination{Server: server}},
	}
	for _, crd := range crds {
		app.Status.Resources = append(app.Status.Resources, appv1.ResourceStatus{Group: "apiextensions.k8s.io", Version: "v1", Kind: kube.CustomResourceDefinitionKind, Name: crd})
	}
	return app
}

func TestManagedCRDIndexFunc(t *testing.T) {
	app := newAppManagingCRD("app", "https://cluster-a", "dummies.argoproj.io")
	app.Status.Resources = append(app.Status.Resources,
		appv1.ResourceStatus{Version: "v1", Kind: "ConfigMap", Namespace: "default", Name: "cm"},
		appv1.ResourceStatus{Group: "example.com", Version: "v1", Kind: kube.CustomResourceDefinitionKind, Name: "not-a-crd"},
	)

	keys, err := ManagedCRDIndexFunc(app)
	require.NoError(t, err)
	assert.Equal(t, []string{"dummies.argoproj.io"}, keys)

	keys, err = ManagedCRDIndexFunc(&corev1.ConfigMap{})
	require.NoError(t, err)
	assert.Empty(t, keys)
}

func TestAppsToNotify(t *testing.T) {
	const crdName = "dummies.argoproj.io"
	crdRef := corev1.ObjectReference{APIVersion: "apiextensions.k8s.io/v1", Kind: kube.CustomResourceDefinitionKind, Name: crdName}

	appInformer := toolscache.NewSharedIndexInformer(&toolscache.ListWatch{}, &appv1.Application{}, 0, toolscache.Indexers{ManagedCRDIndex: ManagedCRDIndexFunc})
	byName := newAppManagingCRD("by-name", "", crdName)
	byName.Spec.Destination.Name = "cluster-a"
	for _, app := range []*appv1.Application{
		newAppManagingCRD("same-cluster", "https://cluster-a/", crdName),
		newAppManagingCRD("other-cluster", "https://cluster-b", crdName),
		newAppManagingCRD("other-crd", "https://cluster-a", "others.argoproj.io"),
		byName,
	} {
		require.NoError(t, appInformer.GetIndexer().Add(app))
	}

	db := &dbmocks.ArgoDB{}
	db.EXPECT().GetClusterServersByName(mock.Anything, "cluster-a").Return([]string{"https://cluster-a"}, nil)
	c := &liveStateCache{db: db, appInformer: appInformer}
	want := map[string]bool{"argocd/same-cluster": true, "argocd/by-name": true}

	t.Run("CRD update refreshes the apps managing it on the same cluster", func(t *testing.T) {
		crd := &cache.Resource{Ref: crdRef, Info: &ResourceInfo{}}
		assert.Equal(t, want, c.appsToNotify("https://cluster-a", crdRef, crd, crd, nil))
	})

	t.Run("cluster server with a trailing slash", func(t *testing.T) {
		crd := &cache.Resource{Ref: crdRef, Info: &ResourceInfo{}}
		assert.Equal(t, want, c.appsToNotify("https://cluster-a/", crdRef, crd, crd, nil))
	})

	t.Run("CRD deletion refreshes the apps managing it", func(t *testing.T) {
		crd := &cache.Resource{Ref: crdRef, Info: &ResourceInfo{}}
		assert.Equal(t, want, c.appsToNotify("https://cluster-a", crdRef, nil, crd, nil))
	})

	t.Run("CRD tracked by an app does not fall back to the index", func(t *testing.T) {
		crd := &cache.Resource{Ref: crdRef, Info: &ResourceInfo{AppName: "tracked"}}
		assert.Equal(t, map[string]bool{"tracked": true}, c.appsToNotify("https://cluster-a", crdRef, crd, nil, nil))
	})

	t.Run("other resources are not looked up in the index", func(t *testing.T) {
		cmRef := corev1.ObjectReference{APIVersion: "v1", Kind: "ConfigMap", Namespace: "default", Name: crdName}
		cm := &cache.Resource{Ref: cmRef, Info: &ResourceInfo{}}
		assert.Empty(t, c.appsToNotify("https://cluster-a", cmRef, cm, nil, nil))
	})

	t.Run("no app informer", func(t *testing.T) {
		crd := &cache.Resource{Ref: crdRef, Info: &ResourceInfo{}}
		assert.Empty(t, (&liveStateCache{}).appsToNotify("https://cluster-a", crdRef, crd, nil, nil))
	})
}

func TestHandleResourceUpdated(t *testing.T) {
	const crdName = "dummies.argoproj.io"
	crdRef := corev1.ObjectReference{APIVersion: "apiextensions.k8s.io/v1", Kind: kube.CustomResourceDefinitionKind, Name: crdName}

	appInformer := toolscache.NewSharedIndexInformer(&toolscache.ListWatch{}, &appv1.Application{}, 0, toolscache.Indexers{ManagedCRDIndex: ManagedCRDIndexFunc})
	require.NoError(t, appInformer.GetIndexer().Add(newAppManagingCRD("crd-app", "https://cluster-a", crdName)))

	newCache := func(notified *[]map[string]bool, ignoreResourceUpdatesEnabled bool) *liveStateCache {
		return &liveStateCache{
			db:            &dbmocks.ArgoDB{},
			appInformer:   appInformer,
			cacheSettings: cacheSettings{ignoreResourceUpdatesEnabled: ignoreResourceUpdatesEnabled},
			onObjectUpdated: func(managedByApp map[string]bool, _ corev1.ObjectReference) {
				*notified = append(*notified, managedByApp)
			},
		}
	}

	t.Run("untracked CRD update refreshes the apps managing it", func(t *testing.T) {
		var notified []map[string]bool
		crd := &cache.Resource{Ref: crdRef, Info: &ResourceInfo{}}
		newCache(&notified, true).handleResourceUpdated("https://cluster-a", crd, crd, nil)
		assert.Equal(t, []map[string]bool{{"argocd/crd-app": true}}, notified)
	})

	t.Run("untracked CRD delete refreshes the apps managing it", func(t *testing.T) {
		var notified []map[string]bool
		crd := &cache.Resource{Ref: crdRef, Info: &ResourceInfo{}}
		newCache(&notified, true).handleResourceUpdated("https://cluster-a", nil, crd, nil)
		assert.Equal(t, []map[string]bool{{"argocd/crd-app": true}}, notified)
	})

	t.Run("update with an unchanged manifest hash is ignored", func(t *testing.T) {
		var notified []map[string]bool
		ref := corev1.ObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "default", Name: "guestbook"}
		oldRes := &cache.Resource{Ref: ref, Info: &ResourceInfo{AppName: "guestbook", manifestHash: "hash"}}
		newRes := &cache.Resource{Ref: ref, Info: &ResourceInfo{AppName: "guestbook", manifestHash: "hash"}}
		newCache(&notified, true).handleResourceUpdated("https://cluster-a", newRes, oldRes, nil)
		assert.Empty(t, notified)
	})

	t.Run("update with an unchanged manifest hash refreshes the app when ignoring updates is disabled", func(t *testing.T) {
		var notified []map[string]bool
		ref := corev1.ObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "default", Name: "guestbook"}
		oldRes := &cache.Resource{Ref: ref, Info: &ResourceInfo{AppName: "guestbook", manifestHash: "hash"}}
		newRes := &cache.Resource{Ref: ref, Info: &ResourceInfo{AppName: "guestbook", manifestHash: "hash"}}
		newCache(&notified, false).handleResourceUpdated("https://cluster-a", newRes, oldRes, nil)
		assert.Equal(t, []map[string]bool{{"guestbook": true}}, notified)
	})
}

func TestLoadCacheSettings_ClusterCABundle(t *testing.T) {
	t.Parallel()
	caBundle := strings.TrimSpace(testutil.MustLoadFileToString("../../test/fixture/certs/argocd-test-ca.crt"))
	kubeClient, settingsManager := fixtures(t.Context(), nil)
	_, err := kubeClient.CoreV1().ConfigMaps("default").Create(t.Context(), &corev1.ConfigMap{
		Name:      common.ArgoCDClusterCAConfigMapName,
		Namespace: "default",
		Labels: map[string]string{
			"app.kubernetes.io/part-of": "argocd",
		},
		Data: map[string]string{
			common.ArgoCDClusterCAConfigMapKey: caBundle,
		},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	ch := liveStateCache{
		settingsMgr: settingsManager,
	}

	res, err := ch.loadCacheSettings()
	require.NoError(t, err)

	assert.Equal(t, []byte(caBundle), res.clusterCABundle)
}

func TestClusterCacheRESTConfig_WarningHandler(t *testing.T) {
	previousLevel := log.GetLevel()
	t.Cleanup(func() { log.SetLevel(previousLevel) })
	cluster := &appv1.Cluster{Server: "https://example.com"}

	log.SetLevel(log.InfoLevel)
	restConfig, err := clusterCacheRESTConfig(cluster)
	require.NoError(t, err)
	assert.Equal(t, rest.NoWarnings{}, restConfig.WarningHandler, "API warnings must be suppressed below debug level")

	log.SetLevel(log.DebugLevel)
	restConfig, err = clusterCacheRESTConfig(cluster)
	require.NoError(t, err)
	assert.Nil(t, restConfig.WarningHandler, "API warnings must be logged at debug level")
}

func TestInvalidate_DefaultCABundleChange(t *testing.T) {
	t.Parallel()
	caBundle := []byte(strings.TrimSpace(testutil.MustLoadFileToString("../../test/fixture/certs/argocd-test-ca.crt")))
	ownCA := []byte(testutil.MustLoadFileToString("../../test/fixture/certs/argocd-test-server.crt"))
	fourOpts := []any{mock.Anything, mock.Anything, mock.Anything, mock.Anything}
	fiveOpts := append(fourOpts, mock.Anything)

	newFixture := func(bundle []byte) (*dbmocks.ArgoDB, map[string]*mocks.ClusterCache, liveStateCache) {
		db := &dbmocks.ArgoDB{}
		db.EXPECT().GetCluster(mock.Anything, "https://uses-default-ca").Return(&appv1.Cluster{
			Server:          "https://uses-default-ca",
			DefaultCABundle: bundle,
		}, nil).Maybe()
		db.EXPECT().GetCluster(mock.Anything, "https://has-own-ca").Return(&appv1.Cluster{
			Server:          "https://has-own-ca",
			DefaultCABundle: bundle,
			Config:          appv1.ClusterConfig{CAData: ownCA},
		}, nil).Maybe()
		db.EXPECT().GetCluster(mock.Anything, appv1.KubernetesInternalAPIServerAddr).Return(&appv1.Cluster{
			Server:          appv1.KubernetesInternalAPIServerAddr,
			DefaultCABundle: bundle,
		}, nil).Maybe()
		db.EXPECT().GetCluster(mock.Anything, "https://insecure").Return(&appv1.Cluster{
			Server:          "https://insecure",
			DefaultCABundle: bundle,
			Config:          appv1.ClusterConfig{Insecure: true},
		}, nil).Maybe()
		db.EXPECT().GetCluster(mock.Anything, "https://requires-bundle").Return(&appv1.Cluster{
			Server:          "https://requires-bundle",
			DefaultCABundle: bundle,
			Config:          appv1.ClusterConfig{TLSClientConfig: appv1.TLSClientConfig{CATrust: appv1.ClusterCATrustBundle}},
		}, nil).Maybe()
		db.EXPECT().GetCluster(mock.Anything, "https://trusts-system").Return(&appv1.Cluster{
			Server:          "https://trusts-system",
			DefaultCABundle: bundle,
			Config:          appv1.ClusterConfig{TLSClientConfig: appv1.TLSClientConfig{CATrust: appv1.ClusterCATrustSystem}},
		}, nil).Maybe()
		db.EXPECT().GetCluster(mock.Anything, "https://unknown").Return(nil, errors.New("not found")).Maybe()

		clusterCaches := map[string]*mocks.ClusterCache{
			"https://uses-default-ca":             {},
			"https://requires-bundle":             {},
			"https://trusts-system":               {},
			"https://has-own-ca":                  {},
			appv1.KubernetesInternalAPIServerAddr: {},
			"https://insecure":                    {},
			"https://unknown":                     {},
		}
		clusters := map[string]cache.ClusterCache{}
		for server, clusterCache := range clusterCaches {
			clusters[server] = clusterCache
		}
		hosts := map[string]*clusterHostsEntry{}
		for server := range clusterCaches {
			hosts[server] = &clusterHostsEntry{}
		}
		return db, clusterCaches, liveStateCache{db: db, clusters: clusters, hosts: hosts}
	}

	t.Run("REST config is refreshed only for clusters relying on the default bundle", func(t *testing.T) {
		t.Parallel()
		db, clusterCaches, clustersCache := newFixture(caBundle)
		clusterCaches["https://uses-default-ca"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://requires-bundle"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://trusts-system"].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches["https://has-own-ca"].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches[appv1.KubernetesInternalAPIServerAddr].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches["https://insecure"].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches["https://unknown"].EXPECT().Invalidate().Return().Once()

		clustersCache.invalidate(cacheSettings{clusterCABundle: caBundle}, true)

		for _, clusterCache := range clusterCaches {
			clusterCache.AssertExpectations(t)
		}
		db.AssertNumberOfCalls(t, "GetCluster", 7)
		assert.NotContains(t, clustersCache.clusters, "https://unknown", "a cluster whose lookup fails must be dropped, not keep its old REST config")
		assert.Len(t, clustersCache.clusters, len(clusterCaches)-1)
	})

	t.Run("removing the bundle rebuilds the REST config of the clusters that relied on it", func(t *testing.T) {
		t.Parallel()
		db, clusterCaches, clustersCache := newFixture(nil)
		clusterCaches["https://uses-default-ca"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://requires-bundle"].EXPECT().Invalidate().Return().Once()
		clusterCaches["https://trusts-system"].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches["https://has-own-ca"].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches[appv1.KubernetesInternalAPIServerAddr].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches["https://insecure"].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches["https://unknown"].EXPECT().Invalidate().Return().Once()

		clustersCache.invalidate(cacheSettings{}, true)

		for _, clusterCache := range clusterCaches {
			clusterCache.AssertExpectations(t)
		}
		db.AssertNumberOfCalls(t, "GetCluster", 7)
		assert.NotContains(t, clustersCache.clusters, "https://requires-bundle", "a cluster requiring the removed bundle must be rebuilt, not keep trusting it")
		assert.NotContains(t, clustersCache.clusters, "https://unknown", "a cluster whose lookup fails must be dropped, not keep its old REST config")
		assert.Len(t, clustersCache.clusters, len(clusterCaches)-2)
		assert.NotContains(t, clustersCache.hosts, "https://requires-bundle")
		assert.NotContains(t, clustersCache.hosts, "https://unknown")
	})

	t.Run("a bundle-only change invalidates just the clusters relying on the bundle", func(t *testing.T) {
		t.Parallel()
		db, clusterCaches, clustersCache := newFixture(caBundle)
		clusterCaches["https://uses-default-ca"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://requires-bundle"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://unknown"].EXPECT().Invalidate().Return().Once()

		hostsBefore := maps.Clone(clustersCache.hosts)

		clustersCache.invalidateClustersUsingDefaultCABundle(cacheSettings{clusterCABundle: caBundle})

		for _, clusterCache := range clusterCaches {
			clusterCache.AssertExpectations(t)
		}
		db.AssertNumberOfCalls(t, "GetCluster", 7)
		assert.Equal(t, caBundle, clustersCache.cacheSettings.clusterCABundle)
		for server, entry := range hostsBefore {
			switch server {
			case "https://unknown":
				assert.NotContains(t, clustersCache.hosts, server, "the hosts index of a dropped cluster must be removed")
			case "https://uses-default-ca", "https://requires-bundle":
				assert.NotSame(t, entry, clustersCache.hosts[server], "the hosts index of %s must be reset", server)
			default:
				assert.Same(t, entry, clustersCache.hosts[server], "the hosts index of %s must be kept", server)
			}
		}
	})

	t.Run("a bundle-only change drops the clusters requiring the removed bundle", func(t *testing.T) {
		t.Parallel()
		db, clusterCaches, clustersCache := newFixture(nil)
		clusterCaches["https://uses-default-ca"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://requires-bundle"].EXPECT().Invalidate().Return().Once()
		clusterCaches["https://unknown"].EXPECT().Invalidate().Return().Once()

		clustersCache.invalidateClustersUsingDefaultCABundle(cacheSettings{})

		for _, clusterCache := range clusterCaches {
			clusterCache.AssertExpectations(t)
		}
		db.AssertNumberOfCalls(t, "GetCluster", 7)
		assert.NotContains(t, clustersCache.clusters, "https://requires-bundle", "a cluster requiring the removed bundle must be rebuilt, not keep trusting it")
		assert.NotContains(t, clustersCache.clusters, "https://unknown", "a cluster whose lookup fails must be dropped, not keep its old REST config")
		assert.Len(t, clustersCache.clusters, len(clusterCaches)-2)
		assert.NotContains(t, clustersCache.hosts, "https://requires-bundle")
		assert.NotContains(t, clustersCache.hosts, "https://unknown")
	})

	t.Run("a settings update with only a new bundle invalidates just the clusters relying on it", func(t *testing.T) {
		t.Parallel()
		db, clusterCaches, clustersCache := newFixture(ownCA)
		clustersCache.cacheSettings = cacheSettings{appInstanceLabelKey: "app", clusterCABundle: caBundle}
		clusterCaches["https://uses-default-ca"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://requires-bundle"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://unknown"].EXPECT().Invalidate().Return().Once()

		clustersCache.applyCacheSettings(cacheSettings{appInstanceLabelKey: "app", clusterCABundle: ownCA})

		for _, clusterCache := range clusterCaches {
			clusterCache.AssertExpectations(t)
		}
		db.AssertNumberOfCalls(t, "GetCluster", 7)
		assert.Equal(t, ownCA, clustersCache.cacheSettings.clusterCABundle)
	})

	t.Run("a settings update with another change and a new bundle invalidates every cluster and rebuilds bundle users", func(t *testing.T) {
		t.Parallel()
		db, clusterCaches, clustersCache := newFixture(ownCA)
		clustersCache.cacheSettings = cacheSettings{appInstanceLabelKey: "app", clusterCABundle: caBundle}
		clusterCaches["https://uses-default-ca"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://requires-bundle"].EXPECT().Invalidate(fiveOpts...).Return().Once()
		clusterCaches["https://trusts-system"].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches["https://has-own-ca"].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches[appv1.KubernetesInternalAPIServerAddr].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches["https://insecure"].EXPECT().Invalidate(fourOpts...).Return().Once()
		clusterCaches["https://unknown"].EXPECT().Invalidate().Return().Once()

		clustersCache.applyCacheSettings(cacheSettings{appInstanceLabelKey: "other", clusterCABundle: ownCA})

		for _, clusterCache := range clusterCaches {
			clusterCache.AssertExpectations(t)
		}
		db.AssertNumberOfCalls(t, "GetCluster", 7)
	})

	t.Run("a settings update without a bundle change invalidates every cluster without rebuilding REST configs", func(t *testing.T) {
		t.Parallel()
		db, clusterCaches, clustersCache := newFixture(caBundle)
		clustersCache.cacheSettings = cacheSettings{appInstanceLabelKey: "app", clusterCABundle: caBundle}
		for _, clusterCache := range clusterCaches {
			clusterCache.EXPECT().Invalidate(fourOpts...).Return().Once()
		}

		clustersCache.applyCacheSettings(cacheSettings{appInstanceLabelKey: "other", clusterCABundle: caBundle})

		for _, clusterCache := range clusterCaches {
			clusterCache.AssertExpectations(t)
		}
		db.AssertNotCalled(t, "GetCluster", mock.Anything, mock.Anything)
	})

	t.Run("an identical settings update invalidates nothing", func(t *testing.T) {
		t.Parallel()
		db, clusterCaches, clustersCache := newFixture(caBundle)
		current := cacheSettings{appInstanceLabelKey: "app", clusterCABundle: caBundle}
		clustersCache.cacheSettings = current

		clustersCache.applyCacheSettings(current)

		for _, clusterCache := range clusterCaches {
			clusterCache.AssertExpectations(t)
		}
		db.AssertNotCalled(t, "GetCluster", mock.Anything, mock.Anything)
	})

	t.Run("the rebuilt REST config trusts the current bundle", func(t *testing.T) {
		t.Parallel()
		_, _, clustersCache := newFixture(caBundle)

		restConfig, err := clustersCache.restConfigUsingDefaultCABundle("https://uses-default-ca", caBundle)
		require.NoError(t, err)
		require.NotNil(t, restConfig)
		tlsConfig, err := utilnet.TLSClientConfig(restConfig.Transport)
		require.NoError(t, err)
		require.NotNil(t, tlsConfig)
		block, _ := pem.Decode(caBundle)
		require.NotNil(t, block)
		bundleCA, err := x509.ParseCertificate(block.Bytes)
		require.NoError(t, err)
		_, err = bundleCA.Verify(x509.VerifyOptions{Roots: tlsConfig.RootCAs})
		require.NoError(t, err, "the rebuilt REST config must trust the default bundle")
		assert.Equal(t, rest.NoWarnings{}, restConfig.WarningHandler, "the rebuilt REST config must keep suppressing API warnings")
	})

	t.Run("the rebuilt REST config trusts the bundle of the settings update, not the one read with the cluster", func(t *testing.T) {
		t.Parallel()
		_, _, clustersCache := newFixture(ownCA)

		restConfig, err := clustersCache.restConfigUsingDefaultCABundle("https://uses-default-ca", caBundle)
		require.NoError(t, err)
		require.NotNil(t, restConfig)
		tlsConfig, err := utilnet.TLSClientConfig(restConfig.Transport)
		require.NoError(t, err)
		require.NotNil(t, tlsConfig)
		settingsPool := x509.NewCertPool()
		require.True(t, settingsPool.AppendCertsFromPEM(caBundle))
		clusterPool := x509.NewCertPool()
		require.True(t, clusterPool.AppendCertsFromPEM(ownCA))
		assert.True(t, tlsConfig.RootCAs.Equal(settingsPool), "the rebuilt REST config must trust the bundle of the settings update")
		assert.False(t, tlsConfig.RootCAs.Equal(clusterPool), "the rebuilt REST config must not trust the bundle read with the cluster")
	})

	t.Run("the REST config rebuilt after removing the bundle falls back to system roots", func(t *testing.T) {
		t.Parallel()
		_, _, clustersCache := newFixture(nil)

		restConfig, err := clustersCache.restConfigUsingDefaultCABundle("https://uses-default-ca", nil)
		require.NoError(t, err)
		require.NotNil(t, restConfig)
		tlsConfig, err := utilnet.TLSClientConfig(restConfig.Transport)
		require.NoError(t, err)
		if tlsConfig != nil {
			assert.Nil(t, tlsConfig.RootCAs, "the removed bundle must no longer be trusted")
		}
	})

	t.Run("clusters that do not rely on the bundle get no rebuilt REST config", func(t *testing.T) {
		t.Parallel()
		_, _, clustersCache := newFixture(caBundle)

		for _, server := range []string{"https://has-own-ca", "https://insecure", "https://trusts-system", appv1.KubernetesInternalAPIServerAddr} {
			restConfig, err := clustersCache.restConfigUsingDefaultCABundle(server, caBundle)
			require.NoError(t, err, server)
			assert.Nil(t, restConfig, server)
		}
	})

	t.Run("a cluster whose lookup fails gets an error", func(t *testing.T) {
		t.Parallel()
		_, _, clustersCache := newFixture(caBundle)

		restConfig, err := clustersCache.restConfigUsingDefaultCABundle("https://unknown", caBundle)
		require.ErrorContains(t, err, "failed to get cluster")
		assert.Nil(t, restConfig)
	})

	t.Run("a cluster requiring the bundle gets an error once the bundle is removed", func(t *testing.T) {
		t.Parallel()
		_, _, clustersCache := newFixture(nil)

		restConfig, err := clustersCache.restConfigUsingDefaultCABundle("https://requires-bundle", nil)
		require.ErrorContains(t, err, `caTrust is "bundle"`)
		assert.Nil(t, restConfig)
	})

	t.Run("REST configs are left untouched when the default bundle did not change", func(t *testing.T) {
		t.Parallel()
		db, clusterCaches, clustersCache := newFixture(caBundle)
		for _, clusterCache := range clusterCaches {
			clusterCache.EXPECT().Invalidate(fourOpts...).Return().Once()
		}

		clustersCache.invalidate(cacheSettings{clusterCABundle: caBundle}, false)

		for _, clusterCache := range clusterCaches {
			clusterCache.AssertExpectations(t)
		}
		db.AssertNotCalled(t, "GetCluster", mock.Anything, mock.Anything)
	})
}

func TestInvalidate_ClustersChangeConcurrently(t *testing.T) {
	t.Parallel()
	const server = "https://unknown"

	tests := []struct {
		name       string
		invalidate func(c *liveStateCache)
	}{
		{
			name:       "invalidate",
			invalidate: func(c *liveStateCache) { c.invalidate(cacheSettings{}, true) },
		},
		{
			name:       "invalidateClustersUsingDefaultCABundle",
			invalidate: func(c *liveStateCache) { c.invalidateClustersUsingDefaultCABundle(cacheSettings{}) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := &dbmocks.ArgoDB{}
			db.EXPECT().GetCluster(mock.Anything, server).Return(nil, errors.New("not found")).Maybe()
			clusterCache := &mocks.ClusterCache{}
			clusterCache.EXPECT().Invalidate(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return().Maybe()
			clusterCache.EXPECT().Invalidate().Return().Maybe()
			c := &liveStateCache{db: db, clusters: map[string]cache.ClusterCache{server: clusterCache}}

			stop := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					select {
					case <-stop:
						return
					default:
					}
					c.lock.Lock()
					delete(c.clusters, server)
					c.clusters[server] = clusterCache
					c.lock.Unlock()
				}
			}()

			for range 100 {
				tt.invalidate(c)
			}
			close(stop)
			<-done
		})
	}
}

func TestGetCluster_TrustsTheCABundleOfTheCacheSettings(t *testing.T) {
	t.Parallel()
	caBundle := []byte(strings.TrimSpace(testutil.MustLoadFileToString("../../test/fixture/certs/argocd-test-ca.crt")))
	serverCert, err := tls.LoadX509KeyPair("../../test/fixture/certs/argocd-test-server.crt", "../../test/fixture/certs/argocd-test-server.key")
	require.NoError(t, err)

	tests := []struct {
		name          string
		clusterBundle []byte
		currentBundle []byte
		wantReached   bool
	}{
		{name: "a bundle added after the cluster was read is trusted", currentBundle: caBundle, wantReached: true},
		{name: "a bundle removed after the cluster was read is no longer trusted", clusterBundle: caBundle},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var reached atomic.Bool
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				reached.Store(true)
				w.WriteHeader(http.StatusNotFound)
			}))
			server.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}}
			server.StartTLS()
			t.Cleanup(server.Close)

			_, settingsMgr := fixtures(t.Context(), nil)
			db := &dbmocks.ArgoDB{}
			db.EXPECT().GetApplicationControllerReplicas().Return(1).Maybe()
			clustersCache := liveStateCache{
				clusters:        map[string]cache.ClusterCache{},
				hosts:           map[string]*clusterHostsEntry{},
				clusterSharding: sharding.NewClusterSharding(db, 0, 1, common.DefaultShardingAlgorithm),
				settingsMgr:     settingsMgr,
				cacheSettings:   cacheSettings{clusterCABundle: tt.currentBundle},
			}

			clusterCache, err := clustersCache.getCluster(&appv1.Cluster{Server: server.URL, DefaultCABundle: tt.clusterBundle})
			require.NoError(t, err)
			_ = clusterCache.EnsureSynced()

			assert.Equal(t, tt.wantReached, reached.Load())
		})
	}
}

func TestLoadCacheSettings_InvalidClusterCABundleIsIgnored(t *testing.T) {
	t.Parallel()
	kubeClient, settingsManager := fixtures(t.Context(), nil)
	_, err := kubeClient.CoreV1().ConfigMaps("default").Create(t.Context(), &corev1.ConfigMap{
		Name:      common.ArgoCDClusterCAConfigMapName,
		Namespace: "default",
		Labels: map[string]string{
			"app.kubernetes.io/part-of": "argocd",
		},
		Data: map[string]string{
			common.ArgoCDClusterCAConfigMapKey: "not a certificate",
		},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	ch := liveStateCache{
		settingsMgr: settingsManager,
	}

	res, err := ch.loadCacheSettings()
	require.NoError(t, err)

	assert.Nil(t, res.clusterCABundle)
}

func TestCompareCacheSettings(t *testing.T) {
	t.Parallel()
	caBundle := []byte("bundle")
	base := cacheSettings{appInstanceLabelKey: "app", clusterCABundle: caBundle}
	withLabel := func(s cacheSettings, label string) cacheSettings {
		s.appInstanceLabelKey = label
		return s
	}
	withBundle := func(s cacheSettings, bundle []byte) cacheSettings {
		s.clusterCABundle = bundle
		return s
	}
	overrides := map[string]appv1.ResourceOverride{
		"apps/Deployment": {IgnoreDifferences: appv1.OverrideIgnoreDiff{JQPathExpressions: []string{".status"}}},
	}
	newNormalizer := func() diff.Normalizer {
		normalizer, err := normalizers.NewIgnoreNormalizer(nil, overrides, normalizers.IgnoreNormalizerOpts{})
		require.NoError(t, err)
		return normalizer
	}
	base.resourceOverrides = overrides
	base.resourceUpdatesNormalizer = newNormalizer()
	withNormalizer := func(s cacheSettings, normalizer diff.Normalizer) cacheSettings {
		s.resourceUpdatesNormalizer = normalizer
		return s
	}

	tests := []struct {
		name                 string
		next                 cacheSettings
		otherSettingsChanged bool
		caBundleChanged      bool
	}{
		{name: "identical settings", next: base},
		{name: "the normalizer was built again from the same rules", next: withNormalizer(base, newNormalizer())},
		{name: "only the bundle changed", next: withBundle(base, []byte("rotated")), caBundleChanged: true},
		{name: "the bundle was removed", next: withBundle(base, nil), caBundleChanged: true},
		{name: "another setting changed", next: withLabel(base, "other"), otherSettingsChanged: true},
		{name: "another setting and the bundle changed", next: withBundle(withLabel(base, "other"), nil), otherSettingsChanged: true, caBundleChanged: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			otherSettingsChanged, caBundleChanged := compareCacheSettings(base, tt.next)
			assert.Equal(t, tt.otherSettingsChanged, otherSettingsChanged)
			assert.Equal(t, tt.caBundleChanged, caBundleChanged)
			assert.Equal(t, caBundle, base.clusterCABundle, "comparing must not modify the caller's settings")
			assert.NotNil(t, base.resourceUpdatesNormalizer, "comparing must not modify the caller's settings")
		})
	}
}
