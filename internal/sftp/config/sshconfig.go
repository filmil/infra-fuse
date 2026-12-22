// SPDX-License-Identifier: Apache-2.0

package config

import (
	"bufio"
	"errors"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// SSHHostEntry holds resolved OpenSSH config fields for a single host alias.
type SSHHostEntry struct {
	HostName              string
	User                  string
	Port                  int
	IdentityFiles         []string
	KnownHostsFile        string
	StrictHostKeyChecking string
}

type sshBlock struct {
	patterns []string
	options  []sshOption
}

type sshOption struct {
	key string
	val string
}

// SSHConfig holds parsed Host blocks from ~/.ssh/config and included files.
type SSHConfig struct {
	blocks []sshBlock
}

// LoadSSHConfig parses path (and any Include globs) into an SSHConfig.
// Missing files are ignored cleanly and yield an empty SSHConfig.
func LoadSSHConfig(filePath string) (*SSHConfig, error) {
	cfg := &SSHConfig{}
	if filePath == "" {
		return cfg, nil
	}
	expanded := ExpandPath(filePath)
	baseDir := filepath.Dir(expanded)
	visited := make(map[string]bool)
	if err := cfg.parseFile(expanded, baseDir, visited); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return cfg, nil
		}
		return nil, err
	}
	return cfg, nil
}

func (c *SSHConfig) parseFile(filePath, baseDir string, visited map[string]bool) error {
	abs, err := filepath.Abs(filePath)
	if err != nil {
		abs = filePath
	}
	if visited[abs] {
		return nil
	}
	visited[abs] = true

	f, err := os.Open(abs)
	if err != nil {
		return err
	}
	defer f.Close()

	// Start with an implicit block matching everything before the first Host line.
	cur := sshBlock{patterns: []string{"*"}}
	hasCur := false

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := stripSSHComment(scanner.Text())
		if line == "" {
			continue
		}
		key, val := splitSSHDirective(line)
		if key == "" || val == "" {
			continue
		}
		lowerKey := strings.ToLower(key)
		switch lowerKey {
		case "include":
			if hasCur {
				c.blocks = append(c.blocks, cur)
				hasCur = false
			}
			for _, pat := range strings.Fields(val) {
				pat = ExpandPath(strings.Trim(pat, `"`))
				if !filepath.IsAbs(pat) {
					pat = filepath.Join(baseDir, pat)
				}
				matches, _ := filepath.Glob(pat)
				sort.Strings(matches)
				for _, m := range matches {
					info, err := os.Stat(m)
					if err != nil || info.IsDir() {
						continue
					}
					if err := c.parseFile(m, baseDir, visited); err != nil {
						return err
					}
				}
			}
		case "host":
			if hasCur {
				c.blocks = append(c.blocks, cur)
			}
			cur = sshBlock{patterns: strings.Fields(val)}
			hasCur = true
		case "match":
			// Stop accumulating into the previous Host block on Match stanzas.
			if hasCur {
				c.blocks = append(c.blocks, cur)
				hasCur = false
			}
			cur = sshBlock{patterns: nil}
		default:
			if !hasCur {
				hasCur = true
			}
			cur.options = append(cur.options, sshOption{key: lowerKey, val: strings.Trim(val, `"`)})
		}
	}
	if hasCur && len(cur.patterns) > 0 {
		c.blocks = append(c.blocks, cur)
	}
	return scanner.Err()
}

// Resolve applies OpenSSH first-match-wins semantics to compute settings for host.
func (c *SSHConfig) Resolve(host string) SSHHostEntry {
	var out SSHHostEntry
	if c == nil {
		return out
	}
	for _, blk := range c.blocks {
		if !matchSSHPatterns(host, blk.patterns) {
			continue
		}
		for _, opt := range blk.options {
			switch opt.key {
			case "hostname":
				if out.HostName == "" {
					out.HostName = strings.ReplaceAll(opt.val, "%h", host)
				}
			case "user":
				if out.User == "" {
					out.User = opt.val
				}
			case "port":
				if out.Port == 0 {
					if p, err := strconv.Atoi(opt.val); err == nil && p > 0 && p <= 65535 {
						out.Port = p
					}
				}
			case "identityfile":
				out.IdentityFiles = append(out.IdentityFiles, opt.val)
			case "userknownhostsfile":
				if out.KnownHostsFile == "" {
					fields := strings.Fields(opt.val)
					if len(fields) > 0 {
						out.KnownHostsFile = fields[0]
					}
				}
			case "stricthostkeychecking":
				if out.StrictHostKeyChecking == "" {
					switch strings.ToLower(opt.val) {
					case "yes", "ask":
						out.StrictHostKeyChecking = StrictHostKeyYes
					case "accept-new":
						out.StrictHostKeyChecking = StrictHostKeyAcceptNew
					case "no", "off":
						out.StrictHostKeyChecking = StrictHostKeyNo
					}
				}
			}
		}
	}
	return out
}

func matchSSHPatterns(host string, patterns []string) bool {
	matched := false
	for _, pat := range patterns {
		if strings.HasPrefix(pat, "!") {
			if ok, _ := path.Match(pat[1:], host); ok {
				return false
			}
			continue
		}
		if ok, _ := path.Match(pat, host); ok {
			matched = true
		}
	}
	return matched
}

func stripSSHComment(line string) string {
	if idx := strings.IndexByte(line, '#'); idx >= 0 {
		line = line[:idx]
	}
	return strings.TrimSpace(line)
}

func splitSSHDirective(line string) (string, string) {
	for i := 0; i < len(line); i++ {
		if line[i] == '=' || line[i] == ' ' || line[i] == '\t' {
			key := strings.TrimSpace(line[:i])
			rest := strings.TrimSpace(line[i+1:])
			rest = strings.TrimLeft(rest, "= \t")
			return key, rest
		}
	}
	return line, ""
}
