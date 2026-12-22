// SPDX-License-Identifier: Apache-2.0

package config

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// State holds persistent OAuth2 tokens and schema version stored in the
// google-drive-ocamlfuse key=value state file.
type State struct {
	// AuthRequestID stores the GAE proxy request identifier, if used.
	AuthRequestID string
	// AuthRequestDate records when the authorization request occurred.
	AuthRequestDate time.Time
	// RefreshToken is the long-lived OAuth2 refresh token.
	RefreshToken string
	// LastAccessToken is the most recently fetched OAuth2 access token.
	LastAccessToken string
	// AccessTokenDate records when LastAccessToken was acquired.
	AccessTokenDate time.Time
	// SavedVersion is the application version that last wrote the cache/state.
	SavedVersion string
}

// EmptyState returns a zero-initialized State with UTC Unix epoch timestamps.
func EmptyState() *State {
	epoch := time.Unix(0, 0).UTC()
	return &State{
		AuthRequestDate: epoch,
		AccessTokenDate: epoch,
	}
}

// LoadStateFile reads a google-drive-ocamlfuse key=value state file from path.
func LoadStateFile(path string) (*State, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	st := EmptyState()
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq < 0 {
			continue
		}
		k := strings.TrimSpace(line[:eq])
		v := strings.TrimSpace(line[eq+1:])
		switch k {
		case "auth_request_id":
			st.AuthRequestID = v
		case "auth_request_date":
			if t, err := parseStateTime(v); err == nil {
				st.AuthRequestDate = t
			}
		case "refresh_token":
			st.RefreshToken = v
		case "last_access_token":
			st.LastAccessToken = v
		case "access_token_date":
			if t, err := parseStateTime(v); err == nil {
				st.AccessTokenDate = t
			}
		case "saved_version":
			st.SavedVersion = v
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return st, nil
}

// LoadStateOrEmpty loads path if present, returning EmptyState if missing.
func LoadStateOrEmpty(path string) (*State, error) {
	st, err := LoadStateFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return EmptyState(), nil
	}
	return st, err
}

// SaveStateFile atomically writes st in sorted key=value format with mode 0600.
func SaveStateFile(path string, st *State) error {
	if st == nil {
		return errors.New("state: nil state")
	}
	kv := map[string]string{
		"access_token_date": formatStateTime(st.AccessTokenDate),
		"auth_request_date": formatStateTime(st.AuthRequestDate),
		"auth_request_id":   st.AuthRequestID,
		"last_access_token": st.LastAccessToken,
		"refresh_token":     st.RefreshToken,
		"saved_version":     st.SavedVersion,
	}
	keys := make([]string, 0, len(kv))
	for k := range kv {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var b bytes.Buffer
	for _, k := range keys {
		fmt.Fprintf(&b, "%s=%s\n", k, kv[k])
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b.Bytes(), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func parseStateTime(s string) (time.Time, error) {
	if s == "" {
		return time.Unix(0, 0).UTC(), nil
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.000Z",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Unix(0, 0).UTC(), fmt.Errorf("unrecognized state timestamp %q", s)
}

func formatStateTime(t time.Time) string {
	if t.IsZero() {
		t = time.Unix(0, 0).UTC()
	}
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}
