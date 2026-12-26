// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
)

func allTestBackends() []struct {
	name          string
	lruMaxEntries int
} {
	return []struct {
		name          string
		lruMaxEntries int
	}{
		{name: BackendSQLite},
		{name: BackendSnapshot},
		{name: BackendSQLiteLRU, lruMaxEntries: 32},
	}
}

func TestBackendRegistryAndDefaults(t *testing.T) {
	got := RegisteredBackends()
	want := []string{BackendSnapshot, BackendSQLite, BackendSQLiteLRU}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("RegisteredBackends() = %v, want %v", got, want)
	}
	for _, name := range []string{"", BackendSQLite, BackendSnapshot, BackendSQLiteLRU} {
		if !IsValidBackend(name) {
			t.Errorf("IsValidBackend(%q) = false, want true", name)
		}
	}
	if IsValidBackend("unknown-backend") {
		t.Errorf("IsValidBackend(unknown-backend) = true, want false")
	}

	dir := t.TempDir()
	if _, err := Open(Options{CacheDir: dir, Backend: "nonexistent"}); err == nil {
		t.Fatalf("Open with unknown backend should fail")
	}
	st, err := Open(Options{CacheDir: dir, InMemory: true})
	if err != nil {
		t.Fatalf("Open default: %v", err)
	}
	defer st.Close()
	if st.BackendName() != BackendSQLite {
		t.Fatalf("default BackendName() = %q, want %q", st.BackendName(), BackendSQLite)
	}
}

func TestAllBackendsConformance(t *testing.T) {
	for _, tc := range allTestBackends() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runBackendConformanceSuite(t, tc.name, tc.lruMaxEntries)
		})
	}
}

func runBackendConformanceSuite(t *testing.T, backend string, lruMax int) {
	t.Helper()
	dir := t.TempDir()
	openOpts := Options{
		CacheDir:         dir,
		Backend:          backend,
		BusyTimeoutMS:    5000,
		InMemory:         true,
		FlushIntervalSec: 300,
		LRUMaxEntries:    lruMax,
	}

	st, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open(%s): %v", backend, err)
	}
	if st.BackendName() != backend {
		t.Fatalf("BackendName() = %q, want %q", st.BackendName(), backend)
	}

	// 1. Metadata CRUD + CleanShutdown + ComputeDiskCacheSize.
	if err := st.InsertMetadata(Metadata{
		DisplayName:       "Filip",
		StorageQuotaLimit: 1000,
		StorageQuotaUsage: 250,
		StartPageToken:    "tok-1",
		CacheSize:         100,
		LastUpdate:        100,
		CleanShutdown:     false,
	}); err != nil {
		t.Fatalf("InsertMetadata: %v", err)
	}
	if st.CheckCleanShutdown() {
		t.Fatalf("CheckCleanShutdown = true, want false")
	}
	if got := st.UpdateCacheSize(50); got != 150 {
		t.Fatalf("UpdateCacheSize(+50) = %d, want 150", got)
	}
	if got := st.UpdateCacheSize(-500); got != 0 {
		t.Fatalf("UpdateCacheSize(-500) = %d, want 0 (clamped)", got)
	}

	// 2. Resource CRUD, indexing, path collisions, trash, and CAS transitions.
	f1, err := st.InsertResource(&Resource{
		RemoteID:   "rid-1",
		Name:       "hello.txt",
		MimeType:   "text/plain",
		Size:       11,
		HasSize:    true,
		ParentPath: "/",
		Path:       "/hello.txt",
		State:      StateSynchronized,
		LastUpdate: 10,
	})
	if err != nil || f1.ID == 0 {
		t.Fatalf("InsertResource(f1) = (%+v, %v)", f1, err)
	}
	fTrash, err := st.InsertResource(&Resource{
		RemoteID:   "rid-1-trash",
		Name:       "hello.txt",
		MimeType:   "text/plain",
		Size:       22,
		HasSize:    true,
		Trashed:    true,
		ParentPath: "/",
		Path:       "/hello.txt",
		State:      StateSynchronized,
		LastUpdate: 11,
	})
	if err != nil {
		t.Fatalf("InsertResource(fTrash): %v", err)
	}
	if got := st.SelectByPath("/hello.txt", false); got == nil || got.RemoteID != "rid-1" {
		t.Fatalf("SelectByPath(non-trashed) = %+v", got)
	}
	if got := st.SelectByPath("/hello.txt", true); got == nil || got.ID != fTrash.ID {
		t.Fatalf("SelectByPath(trashed) = %+v", got)
	}
	if got := st.SelectByID(f1.ID); got == nil || got.Size != 11 {
		t.Fatalf("SelectByID = %+v", got)
	}
	if got := st.SelectByRemoteID("rid-1"); len(got) != 1 || got[0].ID != f1.ID {
		t.Fatalf("SelectByRemoteID = %+v", got)
	}
	if got := st.SelectFirstByRemoteID("rid-1"); got == nil || got.ID != f1.ID {
		t.Fatalf("SelectFirstByRemoteID = %+v", got)
	}

	// CompareAndSwapState and UpdateResourceStateAndSize.
	if st.CompareAndSwapState(f1.ID, StateToDownload, StateDownloading) {
		t.Fatalf("CompareAndSwapState matched wrong expected state")
	}
	if !st.CompareAndSwapState(f1.ID, StateSynchronized, StateToUpload) {
		t.Fatalf("CompareAndSwapState failed on matching expected state")
	}
	if err := st.UpdateResourceStateAndSize(f1.ID, StateSynchronized, 99); err != nil {
		t.Fatalf("UpdateResourceStateAndSize: %v", err)
	}
	if got := st.SelectByID(f1.ID); got == nil || got.State != StateSynchronized || got.Size != 99 {
		t.Fatalf("after UpdateResourceStateAndSize: %+v", got)
	}

	// UpdateResource moving path must clean up the old path key.
	moved := st.SelectByID(f1.ID)
	moved.Path = "/renamed.txt"
	moved.Name = "renamed.txt"
	if err := st.UpdateResource(moved); err != nil {
		t.Fatalf("UpdateResource: %v", err)
	}
	if st.SelectByPath("/hello.txt", false) != nil {
		t.Fatalf("old path /hello.txt should be gone after rename")
	}
	if got := st.SelectByPath("/renamed.txt", false); got == nil || got.ID != f1.ID {
		t.Fatalf("SelectByPath(/renamed.txt) = %+v", got)
	}

	// Negative cache tombstone hidden from SelectByParent and removable via DeleteNotFound.
	if _, err := st.InsertResource(&Resource{
		ParentPath: "/",
		Path:       "/missing.txt",
		State:      StateNotFound,
	}); err != nil {
		t.Fatalf("InsertResource(NotFound): %v", err)
	}
	if kids := st.SelectByParent("/", false); len(kids) != 1 || kids[0].Path != "/renamed.txt" {
		t.Fatalf("SelectByParent(/) = %+v, want only /renamed.txt", kids)
	}
	st.DeleteNotFound("/missing.txt", false)
	if st.SelectByPath("/missing.txt", false) != nil {
		t.Fatalf("DeleteNotFound did not remove tombstone")
	}

	// 3. DeleteDescendants including SQL wildcard characters (_ and %).
	for _, spec := range []struct {
		parent, path string
	}{
		{"/a_b%c", "/a_b%c/child1"},
		{"/a_b%c/sub", "/a_b%c/sub/leaf"},
		{"/axbXc", "/axbXc/untouched"},
	} {
		if _, err := st.InsertResource(&Resource{
			RemoteID:   "r-" + spec.path,
			Name:       filepath.Base(spec.path),
			MimeType:   "text/plain",
			ParentPath: spec.parent,
			Path:       spec.path,
			State:      StateSynchronized,
		}); err != nil {
			t.Fatalf("InsertResource(%s): %v", spec.path, err)
		}
	}
	st.DeleteDescendants("/a_b%c", false)
	if st.SelectByPath("/a_b%c/child1", false) != nil || st.SelectByPath("/a_b%c/sub/leaf", false) != nil {
		t.Fatalf("DeleteDescendants did not remove descendants of /a_b%%c")
	}
	if st.SelectByPath("/axbXc/untouched", false) == nil {
		t.Fatalf("DeleteDescendants wrongly deleted sibling /axbXc/untouched")
	}

	// 4. TouchAllResources, InvalidatePath, InvalidateAllResources, SelectNextFolderToFetch.
	if _, err := st.InsertResource(&Resource{
		RemoteID:   "dir-old",
		Name:       "old",
		MimeType:   FolderMimeType,
		ParentPath: "/",
		Path:       "/old",
		State:      StateToDownload,
		LastUpdate: 5,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.InsertResource(&Resource{
		RemoteID:   "dir-new",
		Name:       "new",
		MimeType:   FolderMimeType,
		ParentPath: "/",
		Path:       "/new",
		State:      StateToDownload,
		LastUpdate: 50,
	}); err != nil {
		t.Fatal(err)
	}
	if next := st.SelectNextFolderToFetch(); next == nil || next.RemoteID != "dir-old" {
		t.Fatalf("SelectNextFolderToFetch = %+v, want dir-old", next)
	}
	st.TouchAllResources(1234)
	if got := st.SelectByPath("/renamed.txt", false); got == nil || got.LastUpdate != 1234 {
		t.Fatalf("TouchAllResources did not update LastUpdate: %+v", got)
	}
	st.InvalidatePath("/renamed.txt", false)
	if got := st.SelectByPath("/renamed.txt", false); got == nil || got.State != StateToDownload {
		t.Fatalf("InvalidatePath did not transition to ToDownload: %+v", got)
	}
	st.InvalidateAllResources()
	if got := st.SelectByPath("/axbXc/untouched", false); got == nil || got.State != StateToDownload {
		t.Fatalf("InvalidateAllResources did not transition to ToDownload: %+v", got)
	}

	// 5. ReplaceDirectoryChildren preserves ToUpload and promotes MD5-matched cached files.
	dirtyChild, err := st.InsertResource(&Resource{
		RemoteID:   "dirty-rid",
		Name:       "dirty.txt",
		MimeType:   "text/plain",
		ParentPath: "/work",
		Path:       "/work/dirty.txt",
		State:      StateToUpload,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.InsertResource(&Resource{
		RemoteID:   "stale-rid",
		Name:       "stale.txt",
		MimeType:   "text/plain",
		ParentPath: "/work",
		Path:       "/work/stale.txt",
		State:      StateSynchronized,
	}); err != nil {
		t.Fatal(err)
	}
	cachedPayload := []byte("verified content")
	sum := md5.Sum(cachedPayload)
	if err := os.WriteFile(st.ContentPath("cached-rid"), cachedPayload, 0o600); err != nil {
		t.Fatal(err)
	}
	replaced, err := st.ReplaceDirectoryChildren("/work", false, []*Resource{
		{RemoteID: "dirty-rid", Name: "dirty.txt", MimeType: "text/plain", ParentPath: "/work", Path: "/work/dirty.txt", State: StateToDownload, LastUpdate: 10},
		{RemoteID: "cached-rid", Name: "cached.txt", MimeType: "text/plain", MD5Checksum: hex.EncodeToString(sum[:]), Size: int64(len(cachedPayload)), HasSize: true, ParentPath: "/work", Path: "/work/cached.txt", State: StateToDownload, LastUpdate: 10},
	})
	if err != nil {
		t.Fatalf("ReplaceDirectoryChildren: %v", err)
	}
	if len(replaced) != 2 {
		t.Fatalf("ReplaceDirectoryChildren len = %d, want 2", len(replaced))
	}
	if st.SelectByPath("/work/stale.txt", false) != nil {
		t.Fatalf("stale child should have been removed")
	}
	if got := st.SelectByPath("/work/dirty.txt", false); got == nil || got.ID != dirtyChild.ID || got.State != StateToUpload {
		t.Fatalf("dirty child not preserved: %+v", got)
	}
	if got := st.SelectByPath("/work/cached.txt", false); got == nil || got.State != StateSynchronized {
		t.Fatalf("MD5-matched child not promoted to Synchronized: %+v", got)
	}

	// 6. ComputeDiskCacheSize ignores backend metadata files and ShrinkCache evicts oldest.
	payload := make([]byte, 1024)
	for _, spec := range []struct {
		id  string
		upd float64
	}{
		{"shrink-old", 1},
		{"shrink-new", 2},
	} {
		if err := os.WriteFile(st.ContentPath(spec.id), payload, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := st.InsertResource(&Resource{
			RemoteID:   spec.id,
			Name:       spec.id,
			MimeType:   "application/octet-stream",
			Size:       int64(len(payload)),
			HasSize:    true,
			ParentPath: "/shrink",
			Path:       "/shrink/" + spec.id,
			State:      StateSynchronized,
			LastUpdate: spec.upd,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush before ComputeDiskCacheSize: %v", err)
	}
	wantDisk := int64(len(cachedPayload) + 2*len(payload))
	if got := st.ComputeDiskCacheSize(); got != wantDisk {
		t.Fatalf("ComputeDiskCacheSize() = %d, want %d", got, wantDisk)
	}
	evicted, freed := st.ShrinkCache(1100, 0)
	if evicted != 1 || freed != 1024 {
		t.Fatalf("ShrinkCache = (%d, %d), want (1, 1024)", evicted, freed)
	}
	if got := st.SelectByPath("/shrink/shrink-old", false); got == nil || got.State != StateToDownload {
		t.Fatalf("shrink-old state after eviction = %+v", got)
	}

	// 7. Upload queue deduplication, FIFO claim, reset, delete.
	u1, err := st.EnqueueUpload(f1.ID, 100)
	if err != nil {
		t.Fatalf("EnqueueUpload(1): %v", err)
	}
	u1Dup, err := st.EnqueueUpload(f1.ID, 101)
	if err != nil || u1Dup.ID != u1.ID {
		t.Fatalf("EnqueueUpload dedup = (%+v, %v), want ID=%d", u1Dup, err, u1.ID)
	}
	u2, err := st.EnqueueUpload(dirtyChild.ID, 102)
	if err != nil {
		t.Fatalf("EnqueueUpload(2): %v", err)
	}
	if st.UploadQueueLength() != 2 {
		t.Fatalf("UploadQueueLength = %d, want 2", st.UploadQueueLength())
	}
	claimed := st.ClaimNextUpload()
	if claimed == nil || claimed.ID != u1.ID || claimed.State != UploadStateUploading {
		t.Fatalf("ClaimNextUpload = %+v, want u1 Uploading", claimed)
	}
	st.ResetUploadEntry(u1.ID)
	st.DeleteUploadEntry(u2.ID)
	if st.UploadQueueLength() != 1 {
		t.Fatalf("UploadQueueLength after delete = %d, want 1", st.UploadQueueLength())
	}

	// 8. Persistence across Close() and Open().
	wantResources := st.ResourceCount()
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Reopen(%s): %v", backend, err)
	}
	if !st2.CheckCleanShutdown() {
		t.Fatalf("reopened CheckCleanShutdown = false, want true")
	}
	if m := st2.SelectMetadata(); m == nil || m.StartPageToken != "tok-1" {
		t.Fatalf("reopened metadata = %+v", m)
	}
	if st2.ResourceCount() != wantResources {
		t.Fatalf("reopened ResourceCount = %d, want %d", st2.ResourceCount(), wantResources)
	}
	if got := st2.SelectByPath("/work/cached.txt", false); got == nil || got.State != StateSynchronized {
		t.Fatalf("reopened /work/cached.txt = %+v", got)
	}
	if st2.UploadQueueLength() != 1 {
		t.Fatalf("reopened UploadQueueLength = %d, want 1", st2.UploadQueueLength())
	}

	// 9. Clear wipes metadata and disk content files across restarts.
	if err := st2.Clear(); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	if err := st2.Close(); err != nil {
		t.Fatalf("Close after Clear: %v", err)
	}
	st3, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Reopen after Clear: %v", err)
	}
	defer st3.Close()
	if st3.ResourceCount() != 0 || st3.SelectMetadata() != nil || st3.UploadQueueLength() != 0 {
		t.Fatalf("state remained after Clear: res=%d meta=%+v uploads=%d",
			st3.ResourceCount(), st3.SelectMetadata(), st3.UploadQueueLength())
	}
	if _, err := os.Stat(st3.ContentPath("cached-rid")); !os.IsNotExist(err) {
		t.Fatalf("Clear did not remove disk content file")
	}
}

func TestAllBackendsConcurrentMutations(t *testing.T) {
	for _, tc := range allTestBackends() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			openOpts := Options{
				CacheDir:         dir,
				Backend:          tc.name,
				InMemory:         true,
				FlushIntervalSec: 300,
				LRUMaxEntries:    tc.lruMaxEntries,
			}
			st, err := Open(openOpts)
			if err != nil {
				t.Fatalf("Open(%s): %v", tc.name, err)
			}

			var wg sync.WaitGroup
			const workers = 4
			const perWorker = 40
			for w := 0; w < workers; w++ {
				w := w
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < perWorker; i++ {
						ins, err := st.InsertResource(&Resource{
							RemoteID:   fmt.Sprintf("w%d-%d", w, i),
							Name:       fmt.Sprintf("w%d-%d", w, i),
							MimeType:   "text/plain",
							ParentPath: "/",
							Path:       fmt.Sprintf("/w%d-%d", w, i),
							State:      StateToDownload,
						})
						if err != nil {
							t.Errorf("InsertResource: %v", err)
							return
						}
						if i%3 == 0 {
							_ = st.UpdateResourceState(ins.ID, StateSynchronized)
						}
						if i%5 == 0 {
							_ = st.DeleteResource(ins.ID)
						}
						if i%10 == 0 {
							if err := st.Flush(); err != nil {
								t.Errorf("Flush: %v", err)
								return
							}
						}
					}
				}()
			}
			wg.Wait()

			wantCount := st.ResourceCount()
			if err := st.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			st2, err := Open(openOpts)
			if err != nil {
				t.Fatalf("Reopen: %v", err)
			}
			defer st2.Close()
			if st2.ResourceCount() != wantCount {
				t.Fatalf("reopened ResourceCount = %d, want %d", st2.ResourceCount(), wantCount)
			}
		})
	}
}

func TestIncrementalFlushOnlyWritesChangedRows(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{CacheDir: dir, Backend: BackendSQLite, InMemory: true, FlushIntervalSec: 300})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	sb := st.backend.(*sqliteBackend)

	if err := st.InsertMetadata(Metadata{DisplayName: "User", StartPageToken: "tok-1"}); err != nil {
		t.Fatalf("InsertMetadata: %v", err)
	}
	const total = 200
	var ids []int64
	for i := 0; i < total; i++ {
		ins, err := st.InsertResource(&Resource{
			RemoteID:   fmt.Sprintf("rid-%d", i),
			Name:       fmt.Sprintf("file-%d.txt", i),
			MimeType:   "text/plain",
			Size:       int64(i),
			HasSize:    true,
			ParentPath: "/",
			Path:       fmt.Sprintf("/file-%d.txt", i),
			State:      StateSynchronized,
			LastUpdate: float64(i),
		})
		if err != nil {
			t.Fatalf("InsertResource(%d): %v", i, err)
		}
		ids = append(ids, ins.ID)
	}
	u1, err := st.EnqueueUpload(ids[0], 10)
	if err != nil {
		t.Fatalf("EnqueueUpload(1): %v", err)
	}
	if _, err := st.EnqueueUpload(ids[1], 11); err != nil {
		t.Fatalf("EnqueueUpload(2): %v", err)
	}

	if err := st.Flush(); err != nil {
		t.Fatalf("initial Flush: %v", err)
	}
	got := sb.flushSnapshotStats()
	if got.txCount != 1 || got.upsertedResources != total || got.deletedResources != 0 || !got.flushedMetadata || got.upsertedUploads != 2 || got.deletedUploads != 0 {
		t.Fatalf("initial flush stats = %+v", got)
	}

	// Clean Flush must not run a SQLite transaction.
	if err := st.Flush(); err != nil {
		t.Fatalf("clean Flush: %v", err)
	}
	if got2 := sb.flushSnapshotStats(); got2.txCount != 1 {
		t.Fatalf("clean Flush incremented txCount: %+v", got2)
	}

	// Single resource state update must upsert only that 1 row.
	if err := st.UpdateResourceState(ids[5], StateToDownload); err != nil {
		t.Fatalf("UpdateResourceState: %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("single update Flush: %v", err)
	}
	got = sb.flushSnapshotStats()
	if got.txCount != 2 || got.upsertedResources != 1 || got.deletedResources != 0 || got.flushedMetadata || got.upsertedUploads != 0 || got.deletedUploads != 0 {
		t.Fatalf("single update flush stats = %+v", got)
	}

	// Single resource delete must delete only that 1 row.
	if err := st.DeleteResource(ids[6]); err != nil {
		t.Fatalf("DeleteResource: %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("single delete Flush: %v", err)
	}
	got = sb.flushSnapshotStats()
	if got.txCount != 3 || got.upsertedResources != 0 || got.deletedResources != 1 {
		t.Fatalf("single delete flush stats = %+v", got)
	}

	// Replacing a path with a new resource ID must delete the old ID and upsert the new one.
	if _, err := st.InsertResource(&Resource{
		RemoteID:   "rid-replaced",
		Name:       "file-7.txt",
		MimeType:   "text/plain",
		Size:       999,
		HasSize:    true,
		ParentPath: "/",
		Path:       "/file-7.txt",
		State:      StateSynchronized,
		LastUpdate: 500,
	}); err != nil {
		t.Fatalf("InsertResource(replace): %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("path replace Flush: %v", err)
	}
	got = sb.flushSnapshotStats()
	if got.upsertedResources != 1 || got.deletedResources != 1 {
		t.Fatalf("path replace flush stats = %+v", got)
	}

	// Deleting an upload entry must only touch upload_queue.
	st.DeleteUploadEntry(u1.ID)
	if err := st.Flush(); err != nil {
		t.Fatalf("upload delete Flush: %v", err)
	}
	got = sb.flushSnapshotStats()
	if got.upsertedResources != 0 || got.deletedResources != 0 || got.upsertedUploads != 0 || got.deletedUploads != 1 {
		t.Fatalf("upload delete flush stats = %+v", got)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestIncrementalFlushWriteThroughAndDirectoryReplace(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{CacheDir: dir, Backend: BackendSQLite, InMemory: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	sb := st.backend.(*sqliteBackend)

	for i := 0; i < 20; i++ {
		if _, err := st.InsertResource(&Resource{
			RemoteID:   fmt.Sprintf("wt-%d", i),
			Name:       fmt.Sprintf("f-%d", i),
			MimeType:   "text/plain",
			ParentPath: "/dir",
			Path:       fmt.Sprintf("/dir/f-%d", i),
			State:      StateSynchronized,
		}); err != nil {
			t.Fatalf("InsertResource(%d): %v", i, err)
		}
	}
	if got := sb.flushSnapshotStats(); got.upsertedResources != 1 {
		t.Fatalf("write-through single insert upserted %d rows, want 1", got.upsertedResources)
	}

	_, err = st.ReplaceDirectoryChildren("/dir", false, []*Resource{
		{RemoteID: "new-a", Name: "a", MimeType: "text/plain", ParentPath: "/dir", Path: "/dir/a", State: StateToDownload},
		{RemoteID: "new-b", Name: "b", MimeType: "text/plain", ParentPath: "/dir", Path: "/dir/b", State: StateToDownload},
	})
	if err != nil {
		t.Fatalf("ReplaceDirectoryChildren: %v", err)
	}
	if got := sb.flushSnapshotStats(); got.deletedResources != 20 || got.upsertedResources != 2 {
		t.Fatalf("ReplaceDirectoryChildren flush stats = %+v, want deleted=20 upserted=2", got)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestSnapshotBackendWALReplayAndTornTailRecovery(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{CacheDir: dir, Backend: BackendSnapshot, InMemory: true, FlushIntervalSec: 300})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := st.InsertMetadata(Metadata{DisplayName: "SnapUser", CleanShutdown: false}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.InsertResource(&Resource{
		RemoteID:   "in-flight-dl",
		Name:       "dl.bin",
		MimeType:   "application/octet-stream",
		ParentPath: "/",
		Path:       "/dl.bin",
		State:      StateDownloading,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.InsertResource(&Resource{
		RemoteID:   "in-flight-ul",
		Name:       "ul.bin",
		MimeType:   "application/octet-stream",
		ParentPath: "/",
		Path:       "/ul.bin",
		State:      StateUploading,
	}); err != nil {
		t.Fatal(err)
	}
	// Flush appends to WAL without compacting or closing cleanly (simulating crash).
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	// Close only the underlying WAL handle without compacting.
	sb := st.backend.(*snapshotBackend)
	_ = sb.walFile.Close()

	// Append garbage bytes simulating a torn WAL frame from power loss.
	walPath := filepath.Join(dir, "cache.wal")
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}
	if _, err := f.Write([]byte{0x00, 0x00, 0x00, 0x40, 0xde, 0xad, 0xbe, 0xef, 0x01, 0x02}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	// Reopen must replay valid WAL frames, drop torn tail, and recover in-flight states.
	st2, err := Open(Options{CacheDir: dir, Backend: BackendSnapshot, InMemory: true})
	if err != nil {
		t.Fatalf("Reopen after torn WAL: %v", err)
	}
	defer st2.Close()

	if st2.CheckCleanShutdown() {
		t.Fatalf("expected CheckCleanShutdown = false after simulated crash")
	}
	if r := st2.SelectByPath("/dl.bin", false); r == nil || r.State != StateToDownload {
		t.Fatalf("/dl.bin after crash recovery = %+v, want StateToDownload", r)
	}
	if r := st2.SelectByPath("/ul.bin", false); r == nil || r.State != StateToUpload {
		t.Fatalf("/ul.bin after crash recovery = %+v, want StateToUpload", r)
	}
	// Verify snapshot backend does not create cache.db.
	if _, err := os.Stat(filepath.Join(dir, "cache.db")); !os.IsNotExist(err) {
		t.Fatalf("snapshot backend should not create cache.db")
	}
}

func TestSQLiteLRUBackendBoundsMemoryAndSpillsToDisk(t *testing.T) {
	dir := t.TempDir()
	const maxLRU = 16
	const total = 150
	st, err := Open(Options{
		CacheDir:      dir,
		Backend:       BackendSQLiteLRU,
		LRUMaxEntries: maxLRU,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	lruBackend := st.backend.(*sqliteLRUBackend)

	for i := 0; i < total; i++ {
		if _, err := st.InsertResource(&Resource{
			RemoteID:   fmt.Sprintf("lru-%d", i),
			Name:       fmt.Sprintf("item-%d.txt", i),
			MimeType:   "text/plain",
			Size:       int64(i),
			HasSize:    true,
			ParentPath: "/",
			Path:       fmt.Sprintf("/item-%d.txt", i),
			State:      StateSynchronized,
			LastUpdate: float64(i),
		}); err != nil {
			t.Fatalf("InsertResource(%d): %v", i, err)
		}
		if got := lruBackend.inMemoryCount(); got > maxLRU {
			t.Fatalf("inMemoryCount() = %d exceeded cap %d after insert %d", got, maxLRU, i)
		}
	}

	if st.ResourceCount() != total {
		t.Fatalf("ResourceCount() = %d, want %d", st.ResourceCount(), total)
	}

	// Cold item-0 was evicted from LRU but must still load seamlessly from SQLite.
	cold := st.SelectByPath("/item-0.txt", false)
	if cold == nil || cold.RemoteID != "lru-0" {
		t.Fatalf("cold SelectByPath(/item-0.txt) = %+v, want lru-0", cold)
	}
	if got := lruBackend.inMemoryCount(); got > maxLRU {
		t.Fatalf("inMemoryCount() = %d exceeded cap %d after cold lookup", got, maxLRU)
	}

	// Updating a cold item not in LRU must persist to SQLite.
	if err := st.UpdateResourceState(cold.ID, StateToDownload); err != nil {
		t.Fatalf("UpdateResourceState: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(Options{CacheDir: dir, Backend: BackendSQLiteLRU, LRUMaxEntries: maxLRU})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st2.Close()
	// Cold startup loads zero resources into RAM until queried.
	if got := st2.backend.(*sqliteLRUBackend).inMemoryCount(); got != 0 {
		t.Fatalf("cold reopened sqlite-lru inMemoryCount() = %d, want 0", got)
	}
	if got := st2.SelectByPath("/item-0.txt", false); got == nil || got.State != StateToDownload {
		t.Fatalf("reopened /item-0.txt = %+v, want StateToDownload", got)
	}
}

func TestVerifyCachedMD5(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{CacheDir: dir, InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	data := []byte("cached content check")
	sum := md5.Sum(data)
	if err := os.WriteFile(st.ContentPath("rid-1"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	res := &Resource{RemoteID: "rid-1", MD5Checksum: hex.EncodeToString(sum[:])}
	if !st.VerifyCachedMD5(res) {
		t.Fatalf("expected MD5 match")
	}
	res.MD5Checksum = "00000000000000000000000000000000"
	if st.VerifyCachedMD5(res) {
		t.Fatalf("expected MD5 mismatch")
	}
}

func TestMemoryBuffersStreamingReadAheadAndWriteFlush(t *testing.T) {
	const blockSize = 128 * 1024
	totalSize := int64(blockSize * 3)
	fullData := make([]byte, totalSize)
	for i := range fullData {
		fullData[i] = byte(i % 251)
	}

	var fetchCalls atomic.Int32
	fetcher := func(_ context.Context, _ string, offset, length int64) ([]byte, error) {
		fetchCalls.Add(1)
		end := offset + length
		if end > int64(len(fullData)) {
			end = int64(len(fullData))
		}
		out := make([]byte, end-offset)
		copy(out, fullData[offset:end])
		return out, nil
	}

	mb := NewMemoryBuffers(blockSize, blockSize*4, 2, false)
	defer mb.Close()

	buf := make([]byte, 4096)
	n, err := mb.ReadAt(context.Background(), "big-1", totalSize, buf, 0, fetcher)
	if err != nil || n != len(buf) {
		t.Fatalf("ReadAt = (%d, %v), want (%d, nil)", n, err, len(buf))
	}
	for i := range buf {
		if buf[i] != fullData[i] {
			t.Fatalf("byte %d = %d, want %d", i, buf[i], fullData[i])
		}
	}

	before := fetchCalls.Load()
	n, err = mb.ReadAt(context.Background(), "big-1", totalSize, buf, 4096, fetcher)
	if err != nil || n != len(buf) {
		t.Fatalf("second ReadAt = (%d, %v)", n, err)
	}
	mb.Close()
	if fetchCalls.Load() > 3 || before == 0 {
		t.Fatalf("unexpected fetch count: before=%d after=%d", before, fetchCalls.Load())
	}

	mb2 := NewMemoryBuffers(blockSize, blockSize*2, 0, false)
	defer mb2.Close()
	cachePath := filepath.Join(t.TempDir(), "write-1")
	if _, err := mb2.WriteAt("write-1", cachePath, []byte("hello world"), 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := mb2.FlushFile("write-1", cachePath); err != nil {
		t.Fatalf("FlushFile: %v", err)
	}
	got, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if string(got) != "hello world" {
		t.Fatalf("flushed data = %q, want %q", string(got), "hello world")
	}
}

func TestXattrsAndExportLinksSerialization(t *testing.T) {
	attrs := map[string]string{"user.foo": "bar:baz;1"}
	encoded := RenderXattrs(attrs)
	parsed := ParseXattrs(encoded)
	if parsed["user.foo"] != "bar:baz;1" {
		t.Fatalf("xattr round-trip failed: %q -> %+v", encoded, parsed)
	}

	links := map[string]string{"application/pdf": "https://example.com/export?format=pdf"}
	encLinks := SerializeExportLinks(links)
	decLinks := ParseExportLinks(encLinks)
	if decLinks["application/pdf"] != links["application/pdf"] {
		t.Fatalf("export links round-trip failed: %q -> %+v", encLinks, decLinks)
	}
}

func populateBenchmarkStore(b *testing.B, dir, backend string, count int) int64 {
	b.Helper()
	st, err := Open(Options{
		CacheDir:         dir,
		Backend:          backend,
		InMemory:         true,
		FlushIntervalSec: 3600,
		LRUMaxEntries:    1024,
	})
	if err != nil {
		b.Fatalf("Open(%s): %v", backend, err)
	}
	var targetID int64
	for i := 0; i < count; i++ {
		ins, err := st.InsertResource(&Resource{
			RemoteID:   fmt.Sprintf("bench-%d", i),
			Name:       fmt.Sprintf("bench-%d.txt", i),
			MimeType:   "text/plain",
			Size:       int64(i),
			HasSize:    true,
			ParentPath: "/",
			Path:       fmt.Sprintf("/bench-%d.txt", i),
			State:      StateSynchronized,
			LastUpdate: float64(i),
		})
		if err != nil {
			b.Fatalf("InsertResource: %v", err)
		}
		if i == 0 {
			targetID = ins.ID
		}
	}
	if err := st.Close(); err != nil {
		b.Fatalf("Close: %v", err)
	}
	return targetID
}

func BenchmarkBackendsColdStart(b *testing.B) {
	for _, backend := range []string{BackendSQLite, BackendSnapshot, BackendSQLiteLRU} {
		backend := backend
		b.Run(backend, func(b *testing.B) {
			dir := b.TempDir()
			populateBenchmarkStore(b, dir, backend, 2000)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				st, err := Open(Options{
					CacheDir:         dir,
					Backend:          backend,
					InMemory:         true,
					FlushIntervalSec: 3600,
					LRUMaxEntries:    1024,
				})
				if err != nil {
					b.Fatalf("Open: %v", err)
				}
				if err := st.Close(); err != nil {
					b.Fatalf("Close: %v", err)
				}
			}
		})
	}
}

func BenchmarkBackendsLookupByPath(b *testing.B) {
	for _, backend := range []string{BackendSQLite, BackendSnapshot, BackendSQLiteLRU} {
		backend := backend
		b.Run(backend, func(b *testing.B) {
			dir := b.TempDir()
			populateBenchmarkStore(b, dir, backend, 2000)
			st, err := Open(Options{
				CacheDir:         dir,
				Backend:          backend,
				InMemory:         true,
				FlushIntervalSec: 3600,
				LRUMaxEntries:    1024,
			})
			if err != nil {
				b.Fatalf("Open: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p := fmt.Sprintf("/bench-%d.txt", i%500)
				if r := st.SelectByPath(p, false); r == nil {
					b.Fatalf("missing %s", p)
				}
			}
			b.StopTimer()
			_ = st.Close()
		})
	}
}

func BenchmarkBackendsIncrementalFlush(b *testing.B) {
	for _, backend := range []string{BackendSQLite, BackendSnapshot, BackendSQLiteLRU} {
		backend := backend
		b.Run(backend, func(b *testing.B) {
			dir := b.TempDir()
			targetID := populateBenchmarkStore(b, dir, backend, 2000)
			st, err := Open(Options{
				CacheDir:         dir,
				Backend:          backend,
				InMemory:         true,
				FlushIntervalSec: 3600,
				LRUMaxEntries:    1024,
			})
			if err != nil {
				b.Fatalf("Open: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				state := StateToDownload
				if i%2 == 0 {
					state = StateSynchronized
				}
				if err := st.UpdateResourceState(targetID, state); err != nil {
					b.Fatalf("UpdateResourceState: %v", err)
				}
				if err := st.Flush(); err != nil {
					b.Fatalf("Flush: %v", err)
				}
			}
			b.StopTimer()
			_ = st.Close()
		})
	}
}
