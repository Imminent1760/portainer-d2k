package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/portainer/d2k/internal/server"
)

func TestWaitForTLSProjection(t *testing.T) {
	dir := t.TempDir()
	cfg := server.Config{
		CertFile: filepath.Join(dir, "tls.crt"),
		KeyFile:  filepath.Join(dir, "tls.key"),
		CAFile:   filepath.Join(dir, "ca.crt"),
		CertPEM:  []byte("committed cert"),
		KeyPEM:   []byte("committed key"),
		CAPEM:    []byte("committed CA"),
	}
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(cfg.CertFile, cfg.CertPEM)
	write(cfg.KeyFile, cfg.KeyPEM)
	write(cfg.CAFile, []byte("previous CA"))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := waitForTLSProjection(ctx, cfg); err == nil {
		t.Fatal("accepted mixed certificate generation")
	}
	write(cfg.CAFile, cfg.CAPEM)
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := waitForTLSProjection(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(cfg.KeyFile); err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := waitForTLSProjection(ctx, cfg); err == nil {
		t.Fatal("accepted missing projected key")
	}
}
