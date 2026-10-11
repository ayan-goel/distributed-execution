package store

import (
	"strings"

	"dispatch.local/dispatch/internal/objectstore"
)

func orphanPageVersions(key string, after objectstore.VersionInventoryCursor, page objectstore.VersionInventoryPage) ([]string, error) {
	// Validate both cleanup domains at the storage boundary before persisting
	// destructive authority. Foreign entries or unusable markers cannot advance it.
	if len(page.Versions) > objectstore.MaxVersionInventoryPage ||
		page.Next.KeyMarker == "" && page.Next.VersionIDMarker != "" ||
		page.Next.KeyMarker != "" && (len(page.Next.KeyMarker) > 1024 || !artifactKeyPattern.MatchString(page.Next.KeyMarker) || !strings.HasPrefix(page.Next.KeyMarker, key)) ||
		page.Next.VersionIDMarker != "" && !validMultipartValue(page.Next.VersionIDMarker) ||
		page.Next != (objectstore.VersionInventoryCursor{}) && page.Next == after {
		return nil, ErrInvalid
	}
	versions := make([]string, 0, len(page.Versions))
	seen := make(map[string]bool, len(page.Versions))
	for _, v := range page.Versions {
		if v.Key != key || !validMultipartValue(v.Version) || v.Version == "null" || seen[v.Version] {
			return nil, ErrInvalid
		}
		seen[v.Version] = true
		versions = append(versions, v.Version)
	}
	return versions, nil
}
