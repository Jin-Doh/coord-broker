package daemon

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
)

// Default unprivileged service account names.
const (
	DefaultLaunchDaemonUser = "_coordbroker"
	DefaultSystemdUser      = "coord-broker"
	DefaultDaemonLabel      = "com.coordbroker.daemon"
)

// ManifestConfig parameterizes OS service manifest generation.
type ManifestConfig struct {
	BinaryPath string
	ConfigPath string
	WorkDir    string
	SockPath   string
	DBPath     string
	LogDir     string
	Label      string
	UserName   string
	GroupName  string
	Env        map[string]string
}

func xmlEscape(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func buildProgramArgs(cfg ManifestConfig) []string {
	args := []string{strings.TrimSpace(cfg.BinaryPath), "daemon", "run"}
	if p := strings.TrimSpace(cfg.ConfigPath); p != "" {
		args = append(args, "--config", p)
	}
	if p := strings.TrimSpace(cfg.SockPath); p != "" {
		args = append(args, "--sock", p)
	}
	if p := strings.TrimSpace(cfg.DBPath); p != "" {
		args = append(args, "--db", p)
	}
	return args
}

func writePlistEnv(b *strings.Builder, env map[string]string) {
	if len(env) == 0 {
		return
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	b.WriteString("    <key>EnvironmentVariables</key>\n    <dict>\n")
	for _, k := range keys {
		fmt.Fprintf(b, "      <key>%s</key>\n      <string>%s</string>\n", xmlEscape(k), xmlEscape(env[k]))
	}
	b.WriteString("    </dict>\n")
}

// GenerateLaunchDaemonPlist renders a macOS LaunchDaemon plist that ALWAYS drops privileges
// to an unprivileged user (default _coordbroker) and refuses to run as root.
func GenerateLaunchDaemonPlist(cfg ManifestConfig) (string, error) {
	if strings.TrimSpace(cfg.BinaryPath) == "" {
		return "", errors.New("manifest: BinaryPath is required")
	}
	label := strings.TrimSpace(cfg.Label)
	if label == "" {
		label = DefaultDaemonLabel
	}
	user := strings.TrimSpace(cfg.UserName)
	if user == "" {
		user = DefaultLaunchDaemonUser
	}
	if strings.EqualFold(user, "root") {
		return "", errors.New("manifest: LaunchDaemon must drop privileges and never run as root")
	}
	group := strings.TrimSpace(cfg.GroupName)
	if group == "" {
		group = user
	}
	logDir := strings.TrimSpace(cfg.LogDir)
	if logDir == "" {
		logDir = "/var/log/coord-broker"
	}
	workDir := strings.TrimSpace(cfg.WorkDir)
	if workDir == "" {
		workDir = "/var/lib/coord-broker"
	}

	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n")
	b.WriteString(`<plist version="1.0">` + "\n  <dict>\n")
	fmt.Fprintf(&b, "    <key>Label</key>\n    <string>%s</string>\n", xmlEscape(label))
	b.WriteString("    <key>ProgramArguments</key>\n    <array>\n")
	for _, a := range buildProgramArgs(cfg) {
		fmt.Fprintf(&b, "      <string>%s</string>\n", xmlEscape(a))
	}
	b.WriteString("    </array>\n")
	fmt.Fprintf(&b, "    <key>UserName</key>\n    <string>%s</string>\n", xmlEscape(user))
	fmt.Fprintf(&b, "    <key>GroupName</key>\n    <string>%s</string>\n", xmlEscape(group))
	fmt.Fprintf(&b, "    <key>WorkingDirectory</key>\n    <string>%s</string>\n", xmlEscape(workDir))
	b.WriteString("    <key>Umask</key>\n    <integer>63</integer>\n") // 0077
	b.WriteString("    <key>RunAtLoad</key>\n    <true/>\n")
	b.WriteString("    <key>KeepAlive</key>\n    <true/>\n")
	fmt.Fprintf(&b, "    <key>StandardOutPath</key>\n    <string>%s</string>\n", xmlEscape(filepath.Join(logDir, "brokerd.out.log")))
	fmt.Fprintf(&b, "    <key>StandardErrorPath</key>\n    <string>%s</string>\n", xmlEscape(filepath.Join(logDir, "brokerd.err.log")))
	writePlistEnv(&b, cfg.Env)
	b.WriteString("  </dict>\n</plist>\n")
	return b.String(), nil
}

// GenerateLaunchAgentPlist renders a user-scoped macOS LaunchAgent plist.
func GenerateLaunchAgentPlist(cfg ManifestConfig) (string, error) {
	if strings.TrimSpace(cfg.BinaryPath) == "" {
		return "", errors.New("manifest: BinaryPath is required")
	}
	label := strings.TrimSpace(cfg.Label)
	if label == "" {
		label = DefaultDaemonLabel + ".agent"
	}
	logDir := strings.TrimSpace(cfg.LogDir)
	if logDir == "" {
		logDir = "/tmp/coord-broker"
	}

	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n")
	b.WriteString(`<plist version="1.0">` + "\n  <dict>\n")
	fmt.Fprintf(&b, "    <key>Label</key>\n    <string>%s</string>\n", xmlEscape(label))
	b.WriteString("    <key>ProgramArguments</key>\n    <array>\n")
	for _, a := range buildProgramArgs(cfg) {
		fmt.Fprintf(&b, "      <string>%s</string>\n", xmlEscape(a))
	}
	b.WriteString("    </array>\n")
	if workDir := strings.TrimSpace(cfg.WorkDir); workDir != "" {
		fmt.Fprintf(&b, "    <key>WorkingDirectory</key>\n    <string>%s</string>\n", xmlEscape(workDir))
	}
	b.WriteString("    <key>LimitLoadToSessionType</key>\n    <array>\n      <string>Aqua</string>\n      <string>Background</string>\n    </array>\n")
	b.WriteString("    <key>Umask</key>\n    <integer>63</integer>\n")
	b.WriteString("    <key>RunAtLoad</key>\n    <true/>\n")
	b.WriteString("    <key>KeepAlive</key>\n    <true/>\n")
	fmt.Fprintf(&b, "    <key>StandardOutPath</key>\n    <string>%s</string>\n", xmlEscape(filepath.Join(logDir, "brokerd.out.log")))
	fmt.Fprintf(&b, "    <key>StandardErrorPath</key>\n    <string>%s</string>\n", xmlEscape(filepath.Join(logDir, "brokerd.err.log")))
	writePlistEnv(&b, cfg.Env)
	b.WriteString("  </dict>\n</plist>\n")
	return b.String(), nil
}

// GenerateSystemdUnit renders a hardened Linux systemd unit running as User=coord-broker.
// Refuses to generate a unit running as root.
func GenerateSystemdUnit(cfg ManifestConfig) (string, error) {
	if strings.TrimSpace(cfg.BinaryPath) == "" {
		return "", errors.New("manifest: BinaryPath is required")
	}
	user := strings.TrimSpace(cfg.UserName)
	if user == "" {
		user = DefaultSystemdUser
	}
	if strings.EqualFold(user, "root") {
		return "", errors.New("manifest: systemd unit must never run as root")
	}
	group := strings.TrimSpace(cfg.GroupName)
	if group == "" {
		group = user
	}
	workDir := strings.TrimSpace(cfg.WorkDir)
	if workDir == "" {
		workDir = "/var/lib/coord-broker"
	}

	var b strings.Builder
	b.WriteString("[Unit]\n")
	b.WriteString("Description=coord-broker unified kernel daemon\n")
	b.WriteString("After=network-online.target\n")
	b.WriteString("Wants=network-online.target\n\n")
	b.WriteString("[Service]\n")
	b.WriteString("Type=simple\n")
	fmt.Fprintf(&b, "User=%s\n", user)
	fmt.Fprintf(&b, "Group=%s\n", group)
	fmt.Fprintf(&b, "WorkingDirectory=%s\n", workDir)
	fmt.Fprintf(&b, "ExecStart=%s\n", strings.Join(buildProgramArgs(cfg), " "))
	b.WriteString("Restart=on-failure\n")
	b.WriteString("RestartSec=3s\n")
	b.WriteString("UMask=0007\n")
	b.WriteString("NoNewPrivileges=true\n")
	b.WriteString("ProtectSystem=strict\n")
	b.WriteString("ProtectHome=true\n")
	b.WriteString("PrivateTmp=true\n")
	if len(cfg.Env) > 0 {
		keys := make([]string, 0, len(cfg.Env))
		for k := range cfg.Env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(&b, "Environment=%s=%s\n", k, cfg.Env[k])
		}
	}
	b.WriteString("\n[Install]\n")
	b.WriteString("WantedBy=multi-user.target\n")
	return b.String(), nil
}
