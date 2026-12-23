package main

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NordSteph/hearth/internal/config"
	"github.com/NordSteph/hearth/internal/wizard"
)

// stubOpenBrowser подменяет openBrowser и возвращает список открытых URL.
func stubOpenBrowser(t *testing.T) *[]string {
	t.Helper()
	var opened []string
	orig := openBrowser
	openBrowser = func(u string) error {
		opened = append(opened, u)
		return nil
	}
	t.Cleanup(func() { openBrowser = orig })
	return &opened
}

func TestMaybeOpenWizardOpensWhenIncomplete(t *testing.T) {
	cfg := &config.Config{DataDir: t.TempDir(), ListenAddr: "0.0.0.0:8787", AdminListenAddr: "127.0.0.1:8788"}
	opened := stubOpenBrowser(t)
	maybeOpenWizard(cfg)
	if len(*opened) != 1 {
		t.Fatalf("opened = %v, want 1 URL", *opened)
	}
	// Мастер открывается на админском порту (Hearth v1, этап 2), а не на
	// публичном wildcard-порту.
	if !strings.Contains((*opened)[0], "127.0.0.1:8788") || !strings.HasSuffix((*opened)[0], "/wizard") {
		t.Fatalf("unexpected wizard URL: %s", (*opened)[0])
	}
}

func TestMaybeOpenWizardSkipsWhenCompleted(t *testing.T) {
	dir := t.TempDir()
	if err := (wizard.State{Completed: true}).Save(dir); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{DataDir: dir, ListenAddr: "127.0.0.1:8787", AdminListenAddr: "127.0.0.1:8788"}
	opened := stubOpenBrowser(t)
	maybeOpenWizard(cfg)
	if len(*opened) != 0 {
		t.Fatalf("browser must not open after wizard completed: %v", *opened)
	}
}

func TestMaybeOpenWizardOpensOnCorruptState(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, wizard.FileName), []byte("{{{"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{DataDir: dir, ListenAddr: "127.0.0.1:8787", AdminListenAddr: "127.0.0.1:8788"}
	opened := stubOpenBrowser(t)
	maybeOpenWizard(cfg)
	if len(*opened) != 1 {
		t.Fatalf("corrupt state must fail open (reopen wizard), got %v", *opened)
	}
}

func TestWaitForListenReturnsWhenPortOpen(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if !waitForListen(ln.Addr().String(), 2*time.Second) {
		t.Fatal("waitForListen must return true for an open port")
	}
}

func TestWaitForListenTimesOutOnClosedPort(t *testing.T) {
	// Занять и освободить порт, затем убедиться, что ожидание истекает.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	start := time.Now()
	if waitForListen(addr, 300*time.Millisecond) {
		t.Fatal("waitForListen must not succeed on a closed port")
	}
	if time.Since(start) < 250*time.Millisecond {
		t.Fatal("waitForListen returned too early")
	}
}
