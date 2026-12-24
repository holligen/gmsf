package osservice

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"strings"
)

// RenderSystemdUnit generates a systemd unit file for cfg.
func RenderSystemdUnit(cfg Config) (string, error) {
	norm, err := cfg.Normalized()
	if err != nil {
		return "", err
	}
	if err := rejectNUL(norm.Executable, norm.WorkingDirectory, norm.Description, norm.User); err != nil {
		return "", err
	}
	if err := rejectNUL(norm.Arguments...); err != nil {
		return "", err
	}
	workDir, err := formatSystemdWorkingDir(norm.WorkingDirectory)
	if err != nil {
		return "", err
	}

	desc := norm.Description
	if desc == "" {
		desc = norm.DisplayName
	}

	execParts := make([]string, 0, 1+len(norm.Arguments))
	execParts = append(execParts, quoteSystemdArg(norm.Executable))
	for _, a := range norm.Arguments {
		execParts = append(execParts, quoteSystemdArg(a))
	}

	var b strings.Builder
	b.WriteString("[Unit]\n")
	fmt.Fprintf(&b, "Description=%s\n", escapeSystemdSpecifiers(sanitizeSingleLine(desc)))
	b.WriteString("After=network-online.target\n")
	b.WriteString("Wants=network-online.target\n\n")

	b.WriteString("[Service]\n")
	b.WriteString("Type=notify\n")
	fmt.Fprintf(&b, "ExecStart=%s\n", strings.Join(execParts, " "))
	fmt.Fprintf(&b, "WorkingDirectory=%s\n", workDir)
	if norm.User != "" {
		fmt.Fprintf(&b, "User=%s\n", escapeSystemdSpecifiers(sanitizeSingleLine(norm.User)))
	}
	b.WriteString("Restart=on-failure\n")
	b.WriteString("RestartSec=5s\n\n")

	b.WriteString("[Install]\n")
	b.WriteString("WantedBy=multi-user.target\n")
	return b.String(), nil
}

func rejectNUL(vals ...string) error {
	for _, v := range vals {
		if strings.IndexByte(v, 0) >= 0 {
			return errors.New("osservice: NUL byte is not permitted in service configuration")
		}
	}
	return nil
}

func rejectXMLControlChars(vals ...string) error {
	for _, v := range vals {
		for i := 0; i < len(v); i++ {
			ch := v[i]
			if ch < 0x20 && ch != '\t' && ch != '\n' && ch != '\r' {
				return fmt.Errorf("osservice: invalid control character 0x%02x in launchd plist field", ch)
			}
		}
	}
	return nil
}

func escapeSystemdSpecifiers(s string) string {
	return strings.ReplaceAll(s, "%", "%%")
}

// formatSystemdWorkingDir formats WorkingDirectory= according to systemd.exec(5)
// (which does not unquote C-style double quotes, expands % specifiers, treats
// leading '-'/'~' as modifiers, and treats trailing '\' as line continuation).
func formatSystemdWorkingDir(dir string) (string, error) {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		return "", errors.New("osservice: working directory must not be empty")
	}
	if strings.ContainsAny(trimmed, "\r\n\x00") {
		return "", errors.New("osservice: working directory must not contain newlines or NUL bytes")
	}
	if trimmed[0] == '-' || trimmed[0] == '~' {
		return "", fmt.Errorf("osservice: invalid working directory %q", dir)
	}
	if strings.HasSuffix(trimmed, `\`) {
		return "", fmt.Errorf("osservice: working directory %q must not end with backslash", dir)
	}
	return escapeSystemdSpecifiers(trimmed), nil
}

func quoteSystemdArg(s string) string {
	s = escapeSystemdSpecifiers(s)
	// systemd.service(5) expands $VAR / ${VAR} even inside double quotes unless $ is doubled to $$.
	s = strings.ReplaceAll(s, "$", "$$")
	if s == "" {
		return `""`
	}
	if !strings.ContainsAny(s, " \t\r\n\"'\\") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 4)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch ch := s[i]; ch {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteByte(ch)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func sanitizeSingleLine(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.TrimSpace(s)
	// Strip trailing backslashes so systemd.syntax(7) cannot treat the line as a continuation.
	for strings.HasSuffix(s, `\`) {
		s = strings.TrimSpace(strings.TrimSuffix(s, `\`))
	}
	return s
}

// RenderLaunchdPlist generates a macOS launchd property list (.plist) XML document for cfg.
func RenderLaunchdPlist(cfg Config) (string, error) {
	norm, err := cfg.Normalized()
	if err != nil {
		return "", err
	}
	if err := rejectXMLControlChars(norm.Name, norm.Executable, norm.WorkingDirectory, norm.Description, norm.User); err != nil {
		return "", err
	}
	if err := rejectXMLControlChars(norm.Arguments...); err != nil {
		return "", err
	}

	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n")
	b.WriteString(`<plist version="1.0">` + "\n")
	b.WriteString("<dict>\n")
	fmt.Fprintf(&b, "\t<key>Label</key>\n\t<string>%s</string>\n", xmlEscape(norm.Name))

	b.WriteString("\t<key>ProgramArguments</key>\n\t<array>\n")
	fmt.Fprintf(&b, "\t\t<string>%s</string>\n", xmlEscape(norm.Executable))
	for _, a := range norm.Arguments {
		fmt.Fprintf(&b, "\t\t<string>%s</string>\n", xmlEscape(a))
	}
	b.WriteString("\t</array>\n")

	fmt.Fprintf(&b, "\t<key>WorkingDirectory</key>\n\t<string>%s</string>\n", xmlEscape(norm.WorkingDirectory))
	if norm.User != "" {
		fmt.Fprintf(&b, "\t<key>UserName</key>\n\t<string>%s</string>\n", xmlEscape(norm.User))
	}
	b.WriteString("\t<key>RunAtLoad</key>\n\t<true/>\n")
	b.WriteString("\t<key>KeepAlive</key>\n\t<true/>\n")
	b.WriteString("</dict>\n")
	b.WriteString("</plist>\n")
	return b.String(), nil
}

func xmlEscape(s string) string {
	var buf bytes.Buffer
	_ = xml.EscapeText(&buf, []byte(s))
	return buf.String()
}
