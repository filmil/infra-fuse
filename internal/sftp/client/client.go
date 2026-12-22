// SPDX-License-Identifier: Apache-2.0

// Package client implements a resilient, auto-reconnecting SSH/SFTP client
// with keepalive probing, host-key verification, and live connection telemetry.
package client

import (
	"context"
	"os"
	"time"
)

// FileInfo holds remote POSIX file metadata returned by SFTP operations.
type FileInfo struct {
	Name      string
	Size      int64
	Mode      os.FileMode
	ModTime   time.Time
	IsDir     bool
	IsSymlink bool
	UID       uint32
	GID       uint32
}

// HostStatus summarizes live connection health and telemetry for one SSH host.
type HostStatus struct {
	Name              string
	Address           string
	RemotePath        string
	State             string
	ReadOnly          bool
	ConnectedSince    time.Time
	LastLatency       time.Duration
	ReconnectCount    int64
	KeepaliveFailures int64
	LastError         string
}

// Client defines the remote SFTP operations used by the FUSE filesystem layer.
type Client interface {
	// Stat returns file metadata following symlinks.
	Stat(ctx context.Context, remotePath string) (*FileInfo, error)
	// Lstat returns file metadata without following a trailing symlink.
	Lstat(ctx context.Context, remotePath string) (*FileInfo, error)
	// ReadDir lists directory entries under remotePath.
	ReadDir(ctx context.Context, remotePath string) ([]*FileInfo, error)
	// ReadLink returns the target of a symbolic link at remotePath.
	ReadLink(ctx context.Context, remotePath string) (string, error)
	// ReadAt reads up to len(buf) bytes from remotePath starting at offset off.
	ReadAt(ctx context.Context, remotePath string, buf []byte, off int64) (int, error)
	// WriteAt writes data to remotePath starting at offset off.
	WriteAt(ctx context.Context, remotePath string, data []byte, off int64) (int, error)
	// Create creates or truncates a regular file at remotePath with mode perm.
	Create(ctx context.Context, remotePath string, perm os.FileMode) error
	// Truncate resizes remotePath to size bytes.
	Truncate(ctx context.Context, remotePath string, size int64) error
	// Mkdir creates a directory at remotePath with mode perm.
	Mkdir(ctx context.Context, remotePath string, perm os.FileMode) error
	// Remove deletes a file or symlink at remotePath.
	Remove(ctx context.Context, remotePath string) error
	// RemoveDirectory deletes an empty directory at remotePath.
	RemoveDirectory(ctx context.Context, remotePath string) error
	// Rename moves oldPath to newPath on the remote host.
	Rename(ctx context.Context, oldPath, newPath string) error
	// Symlink creates a symbolic link at linkPath pointing to target.
	Symlink(ctx context.Context, target, linkPath string) error
	// Chmod updates POSIX permission bits on remotePath.
	Chmod(ctx context.Context, remotePath string, mode os.FileMode) error
	// Chtimes updates access and modification timestamps on remotePath.
	Chtimes(ctx context.Context, remotePath string, atime, mtime time.Time) error
	// Status returns a snapshot of live connection status and telemetry.
	Status() HostStatus
	// Start launches background keepalive monitoring until ctx is cancelled or Close is called.
	Start(ctx context.Context)
	// Close shuts down keepalive monitoring and closes any active SSH/SFTP session.
	Close() error
}
