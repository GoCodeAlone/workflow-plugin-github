package main

import (
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// This is an operator process setting, never a workload input. The proxy must
// enforce destination policy; supplying this setting does not grant egress.
const runnerHTTPSProxyKey = "COMPUTE_GITHUB_RUNNER_HTTPS_PROXY"

func runnerChildEnvironment(dir string) ([]string, error) {
	environment := runnerProcessEnvironment()
	raw, configured := os.LookupEnv(runnerHTTPSProxyKey)
	if !configured {
		return environment, nil
	}
	// exec.Cmd.Dir must have exactly the spelling inspected below. In opt-in
	// mode reject relative/unclean paths before any child is created.
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return nil, errors.New("operator runner HTTPS proxy requires an absolute canonical runner directory")
	}
	invalid := errors.New("invalid operator runner HTTPS proxy configuration")
	if len(raw) == 0 || len(raw) > 2048 || strings.ContainsAny(raw, "\r\n\t ") {
		return nil, invalid
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.Opaque != "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsAny(raw, "?#") {
		return nil, invalid
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil || host == "" || strings.ContainsAny(host, "%\\") {
		return nil, invalid
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 || strconv.Itoa(n) != port {
		return nil, invalid
	}
	if net.ParseIP(host) == nil {
		if len(host) > 253 || strings.ToLower(host) != host {
			return nil, invalid
		}
		for _, label := range strings.Split(host, ".") {
			if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
				return nil, invalid
			}
			for _, c := range label {
				if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
					return nil, invalid
				}
			}
		}
	}
	if raw != "http://"+net.JoinHostPort(host, port) {
		return nil, invalid
	}
	for _, key := range []string{"https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY", "no_proxy", "NO_PROXY"} {
		if value, ok := os.LookupEnv(key); ok && value != "" {
			return nil, errors.New("operator runner HTTPS proxy conflicts with inherited proxy configuration")
		}
	}
	// Runner.Listener loads .env after process startup. Refuse any such override
	// in opt-in mode, including symlinks and unreadable/uncertain directory state.
	if _, err := os.Lstat(filepath.Join(dir, ".env")); !os.IsNotExist(err) {
		return nil, errors.New("operator runner HTTPS proxy requires an absent runner .env file")
	}
	return append(environment, "https_proxy="+raw), nil
}
