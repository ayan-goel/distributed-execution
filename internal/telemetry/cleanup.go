package telemetry

import (
	"dispatch.local/dispatch/internal/store"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	storageCleanupDesc  = prometheus.NewDesc("dispatch_storage_cleanup_pending", "Durable deletion or abort targets awaiting confirmation, including grant grace; excludes undiscovered backend versions/uploads.", []string{"kind"}, nil)
	inventoryDueDesc    = prometheus.NewDesc("dispatch_cleanup_inventory_due", "Sealed storage keys whose initial or repeat inventory scan is due; dataset keys exclude unelapsed post-seal grace.", []string{"kind"}, nil)
	metadataCleanupDesc = prometheus.NewDesc("dispatch_metadata_compactions_pending", "Sealed standalone job or whole-sweep scopes awaiting final metadata compaction receipt.", nil, nil)
)

func collectCleanupMetrics(ch chan<- prometheus.Metric, s store.PlatformSnapshot) {
	// Storage identities are private and unbounded. Export only fixed cleanup
	// classes, with explicit zeros after successful acknowledgement or empty scans.
	for _, group := range []struct {
		desc   *prometheus.Desc
		counts map[string]int64
		kinds  []string
	}{
		{storageCleanupDesc, s.StorageCleanup, []string{"artifact_versions", "dataset_versions", "multipart_aborts", "artifact_orphan_versions", "dataset_orphan_versions"}},
		{inventoryDueDesc, s.CleanupInventory, []string{"multipart", "artifact_orphans", "dataset_orphans"}},
	} {
		for _, kind := range group.kinds {
			ch <- prometheus.MustNewConstMetric(group.desc, prometheus.GaugeValue, float64(group.counts[kind]), kind)
		}
	}
	ch <- prometheus.MustNewConstMetric(metadataCleanupDesc, prometheus.GaugeValue, float64(s.MetadataCompactionsPending))
}
