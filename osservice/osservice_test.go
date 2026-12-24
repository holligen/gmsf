package osservice

import (
	"context"
	"encoding/xml"
	"reflect"
	"strings"
	"testing"
)

func TestParseServiceFlag(t *testing.T) {
	tests := []struct {
		name      string
		args      []string
		wantAct   Action
		wantRem   []string
		wantFound bool
		wantErr   bool
	}{
		{
			name:      "no service flag",
			args:      []string{"-config=/etc/svc/config.yaml", "--port", "8080"},
			wantRem:   []string{"-config=/etc/svc/config.yaml", "--port", "8080"},
			wantFound: false,
		},
		{
			name:      "equals syntax with passthrough flags",
			args:      []string{"-service=install", "-config=/etc/svc/config.yaml", "-verbose"},
			wantAct:   ActionInstall,
			wantRem:   []string{"-config=/etc/svc/config.yaml", "-verbose"},
			wantFound: true,
		},
		{
			name:      "double dash space syntax",
			args:      []string{"-config", "cfg.yaml", "--service", "STATUS"},
			wantAct:   ActionStatus,
			wantRem:   []string{"-config", "cfg.yaml"},
			wantFound: true,
		},
		{
			name:      "run in console",
			args:      []string{"-service=run", "-config=dev.yaml"},
			wantAct:   ActionRun,
			wantRem:   []string{"-config=dev.yaml"},
			wantFound: true,
		},
		{
			name:      "stop parsing after double dash",
			args:      []string{"--", "-service=install"},
			wantRem:   []string{"--", "-service=install"},
			wantFound: false,
		},
		{
			name:      "missing value",
			args:      []string{"-service"},
			wantFound: true,
			wantErr:   true,
		},
		{
			name:      "invalid action",
			args:      []string{"-service=restart"},
			wantFound: true,
			wantErr:   true,
		},
		{
			name:      "duplicate service flag rejected",
			args:      []string{"-service=status", "-service=uninstall"},
			wantFound: true,
			wantErr:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			act, rem, found, err := ParseServiceFlag(tc.args)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil (action=%q)", act)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if found != tc.wantFound {
				t.Fatalf("found = %v, want %v", found, tc.wantFound)
			}
			if act != tc.wantAct {
				t.Fatalf("action = %q, want %q", act, tc.wantAct)
			}
			if !reflect.DeepEqual(rem, tc.wantRem) {
				t.Fatalf("remaining = %v, want %v", rem, tc.wantRem)
			}
		})
	}
}

func TestRunConsole(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ran := false
	err := RunConsole(ctx, func(runCtx context.Context, notify Notifier) error {
		ran = true
		notify.Ready()
		cancel()
		<-runCtx.Done()
		notify.Stopping()
		return nil
	})
	if err != nil {
		t.Fatalf("RunConsole failed: %v", err)
	}
	if !ran {
		t.Fatal("expected callback to run")
	}
}

func TestConfigNormalized(t *testing.T) {
	if _, err := (Config{}).Normalized(); err == nil {
		t.Fatal("expected error for empty name")
	}
	for _, bad := range []string{"bad/name", "-flag-injection", "--root=/tmp", "..", "a;b", "svc$1", "template@"} {
		if _, err := (Config{Name: bad}).Normalized(); err == nil {
			t.Fatalf("expected error for invalid service name %q", bad)
		}
	}
	if _, err := (Config{Name: "orders-svc", User: "root\nExecStartPre=/bin/sh"}).Normalized(); err == nil {
		t.Fatal("expected error for multiline service user")
	}

	norm, err := (Config{Name: "orders-svc"}).Normalized()
	if err != nil {
		t.Fatalf("Normalized failed: %v", err)
	}
	if norm.DisplayName != "orders-svc" {
		t.Errorf("DisplayName = %q, want orders-svc", norm.DisplayName)
	}
	if norm.Executable == "" || norm.WorkingDirectory == "" {
		t.Errorf("expected resolved Executable and WorkingDirectory, got %+v", norm)
	}
}

func TestRenderSystemdUnit(t *testing.T) {
	unit, err := RenderSystemdUnit(Config{
		Name:             "orders-svc",
		Description:      "Orders Microservice",
		Executable:       "/opt/orders/orders-svc",
		WorkingDirectory: "/opt/orders",
		Arguments:        []string{"-config=/etc/orders/config.yaml", "-label", "prod east"},
		User:             "orders",
	})
	if err != nil {
		t.Fatalf("RenderSystemdUnit failed: %v", err)
	}

	checks := []string{
		"Description=Orders Microservice",
		"Type=notify",
		`ExecStart=/opt/orders/orders-svc -config=/etc/orders/config.yaml -label "prod east"`,
		"WorkingDirectory=/opt/orders",
		"User=orders",
		"WantedBy=multi-user.target",
	}
	for _, want := range checks {
		if !strings.Contains(unit, want) {
			t.Errorf("unit missing %q:\n%s", want, unit)
		}
	}

	// Verify newline directive injection and % specifier expansion are neutralized.
	injectedUnit, err := RenderSystemdUnit(Config{
		Name:             "orders-svc",
		Description:      "Orders %u\nUser=root",
		Executable:       "/opt/orders/orders-svc",
		WorkingDirectory: "/opt/orders",
		Arguments:        []string{"-dsn=postgres://user:p%40ss@db/app", "-note", "line1\nExecStartPre=/bin/evil\rline2"},
	})
	if err != nil {
		t.Fatalf("RenderSystemdUnit with special chars failed: %v", err)
	}
	if strings.Contains(injectedUnit, "\nExecStartPre=") || strings.Contains(injectedUnit, "\nUser=root") {
		t.Fatalf("systemd unit contains injected directive:\n%s", injectedUnit)
	}
	if !strings.Contains(injectedUnit, "Description=Orders %%u User=root") {
		t.Fatalf("expected escaped %% specifier in Description:\n%s", injectedUnit)
	}
	if !strings.Contains(injectedUnit, "p%%40ss") {
		t.Fatalf("expected escaped %% specifier in ExecStart arg:\n%s", injectedUnit)
	}

	// Verify WorkingDirectory with spaces is NOT wrapped in literal quotes, $VAR is escaped to $$VAR,
	// and trailing backslash on Description cannot swallow After=network-online.target.
	hardenedUnit, err := RenderSystemdUnit(Config{
		Name:             "orders-svc",
		Description:      `Orders Service \`,
		Executable:       "/opt/My Service/orders-svc",
		WorkingDirectory: "/opt/My Service",
		Arguments:        []string{"--secret=p@ss${USER}$1"},
	})
	if err != nil {
		t.Fatalf("RenderSystemdUnit hardened failed: %v", err)
	}
	if !strings.Contains(hardenedUnit, "WorkingDirectory=/opt/My Service\n") {
		t.Fatalf("expected unquoted WorkingDirectory with spaces:\n%s", hardenedUnit)
	}
	if !strings.Contains(hardenedUnit, "--secret=p@ss$${USER}$$1") {
		t.Fatalf("expected $$ escaping for systemd env expansion:\n%s", hardenedUnit)
	}
	if !strings.Contains(hardenedUnit, "Description=Orders Service\nAfter=network-online.target\n") {
		t.Fatalf("trailing backslash in Description corrupted following directive:\n%s", hardenedUnit)
	}
}

func TestRenderLaunchdPlist(t *testing.T) {
	plist, err := RenderLaunchdPlist(Config{
		Name:             "com.holligen.orders",
		Executable:       "/usr/local/bin/orders-svc",
		WorkingDirectory: "/usr/local/var/orders",
		Arguments:        []string{"-config=/etc/orders/a&b.yaml"},
		User:             "orders",
	})
	if err != nil {
		t.Fatalf("RenderLaunchdPlist failed: %v", err)
	}

	if err := xml.Unmarshal([]byte(plist), new(any)); err != nil {
		t.Fatalf("generated plist is not valid XML: %v\n%s", err, plist)
	}

	checks := []string{
		"<string>com.holligen.orders</string>",
		"<string>/usr/local/bin/orders-svc</string>",
		"<string>-config=/etc/orders/a&amp;b.yaml</string>",
		"<string>/usr/local/var/orders</string>",
		"<key>UserName</key>",
		"<string>orders</string>",
		"<key>RunAtLoad</key>",
	}
	for _, want := range checks {
		if !strings.Contains(plist, want) {
			t.Errorf("plist missing %q:\n%s", want, plist)
		}
	}

	if _, err := RenderLaunchdPlist(Config{
		Name:             "com.holligen.orders",
		Executable:       "/usr/local/bin/orders-svc",
		WorkingDirectory: "/usr/local/var/orders",
		Arguments:        []string{"bad\x07arg"},
	}); err == nil {
		t.Fatal("expected control character in launchd argument to be rejected")
	}
}
